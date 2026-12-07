using Aggregator.IntegrationTests.Infrastructure;
using System.Diagnostics.Metrics;
using Aggregator.Core;
using Aggregator.IntegrationTests.Coordination;
using Aggregator.Ingestion.Core;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Staged.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Aggregator.IntegrationTests.Storage;

[Collection(PostgresCollection.Name)]
public sealed class TickStorageTests(PostgresFixture postgres)
{
    private const string Source = "deribit-btc-perpetual";
    private static readonly DateTimeOffset Time = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static TickRecord Trade(string id, long? seq = null) =>
        new(seq.HasValue ? Source : "alpha", id, "BTC-PERPETUAL", 10m, 20m, Time, Time) { TradeSequence = seq };
    private static TickBatch Batch(params TickRecord[] rows) => new(rows, [], new Dictionary<string, SequenceCheckpoint>());
    private static RejectedRecord Rejected(long seq) => new(Source, "{bad-price", "bad-price", "invalid price", Time) { TradeSequence = seq };

    [Theory]
    [InlineData("AtomicBatch")]
    [InlineData("BatchWithStatus")]
    [InlineData("Staged")]
    public async Task Overlapping_writers_keep_one_copy_and_quarantine_a_conflicting_redelivery(string variant)
    {
        await postgres.ResetAsync();
        await using var host = new StorageHost(postgres, variant);
        var key = Trade("shared");
        var left = host.WriteAsync(Batch(Trade("left"), key));
        var right = host.WriteAsync(Batch(key, Trade("right")));
        var outcomes = await Task.WhenAll(left, right);
        Assert.Equal(3, outcomes.Sum(x => x.Inserted));
        Assert.Equal(1, outcomes.Sum(x => x.Duplicates));

        var conflict = await host.WriteAsync(Batch(key with { Price = 11m }));
        Assert.Equal(1, conflict.Conflicts);
        Assert.Equal(1, conflict.Quarantined);
        Assert.Equal(10m, (await host.Queries.ExecuteAsync(new GetTickQuery("alpha", "shared")))!.Price);
        var page = await host.Queries.ExecuteAsync(new SearchTicksQuery(Limit: 2));
        Assert.Equal(2, page.Items.Count);
        Assert.Single((await host.Queries.ExecuteAsync(new SearchTicksQuery(After: page.NextCursor, Limit: 2))).Items);
    }

    [Theory]
    [InlineData("AtomicBatch")]
    [InlineData("BatchWithStatus")]
    [InlineData("Staged")]
    public async Task Replay_after_final_commit_preserves_both_identical_Kraken_observations(string variant)
    {
        await postgres.ResetAsync();
        await using var host = new StorageHost(postgres, variant);
        var observation = new TradeFields("XBT/USD", 10m, 20m, Time.ToUnixTimeSeconds() + 0.0000001m, "b", "l", "");
        var first = Trade(Guid.NewGuid().ToString()) with { ProviderId = "gamma", Ticker = observation.Ticker, Observation = observation };
        var batch = Batch(first, first with { TradeId = Guid.NewGuid().ToString() });
        await host.WriteAsync(batch);
        await host.RestartAsync();
        var replay = await host.WriteAsync(batch);

        Assert.Equal(2, replay.Duplicates);
        Assert.Equal(2, await host.CountAsync("ticks"));
        var tail = await host.Queries.ExecuteAsync(new GetObservationTailQuery("gamma", "XBT/USD", 50));
        Assert.Equal(new[] { observation, observation }, tail);
    }

    [Theory]
    [InlineData("AtomicBatch", 0)]
    [InlineData("BatchWithStatus", 0)]
    [InlineData("Staged", 9)]
    public async Task Failed_quarantine_preserves_the_checkpoint_and_restart_finishes_the_batch(string variant, int visible)
    {
        await postgres.ResetAsync();
        await using var host = new StorageHost(postgres, variant);
        var latencySamples = 0;
        var latency = AggregatorTelemetry.ReceiveToCommitMs;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, subscriber) =>
        {
            if (instrument == latency) subscriber.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<double>((_, _, _, _) => Interlocked.Increment(ref latencySamples));
        listener.Start();
        await host.WriteAsync(Batch(Trade("100", 100)));
        var rows = Enumerable.Range(101,10).Where(n => n != 105).Select(n => Trade(n.ToString(), n)).ToArray();
        var batch = Batch(rows) with { Rejected = [Rejected(105)] };
        var table = variant == "BatchWithStatus" ? "ingest_results" : "rejected_ticks";
        await host.SqlAsync($"ALTER TABLE {table} ADD CONSTRAINT injected_failure CHECK (reason_code IS NULL)");
        try
        {
            await Assert.ThrowsAsync<PostgresException>(() => host.WriteAsync(batch));
            Assert.Equal(1 + visible, await host.CountAsync("ticks"));
            Assert.Equal(1 + visible, latencySamples);
            Assert.Equal(100, (await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source))).Confirmed);
        }
        finally { await host.SqlAsync($"ALTER TABLE {table} DROP CONSTRAINT injected_failure"); }

        await host.RestartAsync();
        await host.WriteAsync(batch);
        Assert.Equal(10, await host.CountAsync("ticks"));
        Assert.Equal(10, latencySamples);
        Assert.Equal(110, (await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source))).Confirmed);
        Assert.Equal(variant == "BatchWithStatus" ? 11 : 1, await host.CountAsync(table));
    }

    [Theory]
    [InlineData("AtomicBatch")]
    [InlineData("BatchWithStatus")]
    [InlineData("Staged")]
    public async Task Independent_gap_schedules_survive_restart_and_late_trades_close_suspended_ranges(string variant)
    {
        await postgres.ResetAsync();
        await using var host = new StorageHost(postgres, variant);
        var ct = TestContext.Current.CancellationToken;
        await host.Recovery.ExecuteAsync(new StartTradeCollectionCommand(Source, "BTC-PERPETUAL", 100), ct);
        await host.WriteAsync(Batch(Trade("100",100), Trade("104",104)));
        async Task<TradeGapAttempt> Claim(Guid lease) => Assert.IsType<TradeGapAttempt>(
            await host.Recovery.ExecuteAsync(new ClaimTradeGapCommand(Source, lease, TimeSpan.FromMinutes(1)), ct));
        var lease = Guid.NewGuid();
        var old = await Claim(lease);
        Assert.Equal((101L,103L), (old.First,old.Last));
        await host.Recovery.ExecuteAsync(new FinishTradeGapCommand(old.Id, lease, TradePageOutcome.Empty, TimeSpan.Zero, TimeSpan.Zero), ct);
        old = await Claim(lease);
        await host.Recovery.ExecuteAsync(new FinishTradeGapCommand(old.Id, lease, TradePageOutcome.Empty, TimeSpan.Zero, TimeSpan.Zero), ct);
        await host.RestartAsync();
        await host.WriteAsync(Batch(Trade("106",106)));
        var fresh = await Claim(Guid.NewGuid());
        Assert.Equal((105L,105L), (fresh.First,fresh.Last));
        await host.WriteAsync(Batch(Trade("102",102), Trade("105",105)));
        var state = await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source));
        Assert.Equal(100, state.CollectionStart);
        Assert.Equal(100, state.Confirmed);
        Assert.Equal(new[] { new MissingTradeRange(101,101), new MissingTradeRange(103,103) }, state.Missing);
        Assert.Null(await host.Recovery.ExecuteAsync(new ClaimTradeGapCommand(Source, Guid.NewGuid(), TimeSpan.FromMinutes(1)), ct));
        await host.WriteAsync(Batch(Trade("101",101), Trade("103",103)));
        Assert.Equal(106, (await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source))).Confirmed);
    }

    [Theory]
    [InlineData("AtomicBatch")]
    [InlineData("BatchWithStatus")]
    [InlineData("Staged")]
    public async Task Simultaneous_starts_elect_one_durable_floor(string variant)
    {
        await postgres.ResetAsync();
        await using var host = new StorageHost(postgres, variant);
        var ct = TestContext.Current.CancellationToken;
        Task Start(long first) => host.Recovery.ExecuteAsync(new StartTradeCollectionCommand(Source, "BTC-PERPETUAL", first), ct);
        await Task.WhenAll(Start(8400), Start(8500));
        var initial = await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source));
        var first = Assert.IsType<long>(initial.CollectionStart);
        Assert.Contains(first, new long[] { 8400, 8500 });
        Assert.Equal(new MissingTradeRange(first, first), Assert.Single(initial.Missing));

        await host.RestartAsync();
        await Start(1);
        await host.WriteAsync(Batch(Trade("late", first - 1), Trade("first", first)));
        var state = await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source));
        Assert.Equal(first, state.CollectionStart);
        Assert.Equal(first, state.Confirmed);
        Assert.Empty(state.Missing);
    }

    [Fact]
    public async Task Another_staged_writer_cannot_advance_past_an_unfinished_batch()
    {
        await postgres.ResetAsync();
        await using var first = new StorageHost(postgres, "Staged");
        await using var other = new StorageHost(postgres, "Staged");
        await first.WriteAsync(Batch(Trade("100",100)));
        var next = Batch(Trade("101",101));
        var later = Batch(Trade("102",102));
        await using var scope = first.Services.CreateAsyncScope();
        var active = scope.ServiceProvider.GetRequiredService<IStagedTicksModule>();
        await active.ExecuteAsync(new StoreTicksCommand(next));
        await Assert.ThrowsAsync<InvalidOperationException>(() => other.WriteAsync(later));
        Assert.NotNull(await other.Queries.ExecuteAsync(new GetTickQuery(Source, "102")));
        Assert.Equal(100, (await other.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source))).Confirmed);

        await active.ExecuteAsync(new StoreRejectedCommand(next.CommandId));
        await active.ExecuteAsync(new AdvanceCheckpointCommand(next.CommandId));
        await other.WriteAsync(later);
        Assert.Equal(102, (await other.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source))).Confirmed);
    }

    [Fact]
    public async Task Staged_quarantine_outage_allows_new_trades_and_replays_errors_after_restart()
    {
        await postgres.ResetAsync();
        await using var host = new StorageHost(postgres, "Staged");
        await host.WriteAsync(Batch(Trade("100", 100)));
        await host.SqlAsync("ALTER TABLE rejected_ticks ADD CONSTRAINT unavailable CHECK (false)");
        var batch = Batch(Trade("101", 101), Trade("100", 100) with { Price = 11m }) with { Rejected = [Rejected(102)] };
        try
        {
            await host.AdmitAsync(batch);
            await Assert.ThrowsAsync<PostgresException>(host.DrainAsync);
            await host.RestartAsync();
            await host.StartWritersAsync();
            var queue = host.Services.GetRequiredService<IIngestionQueue>();
            await queue.EnqueueAsync(new IngestItem(Source, Trade("103", 103), null, 0, 103), TestContext.Current.CancellationToken);
            await Eventually.HoldsAsync(async () => await host.CountAsync("ticks") == 3, "later live trade stored during quarantine outage");
            Assert.Equal(3, await host.CountAsync("ticks"));
            Assert.Equal(0, await host.CountAsync("rejected_ticks"));
            Assert.Equal(2, await host.CountAsync("pending_stream_batches"));
            Assert.Equal(100, (await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source))).Confirmed);
            await host.RestartAsync();
        }
        finally { await host.SqlAsync("ALTER TABLE rejected_ticks DROP CONSTRAINT unavailable"); }
        await host.StartWritersAsync();
        await Eventually.HoldsAsync(async () => await host.CountAsync("pending_stream_batches") == 0, "recovery with no new trades");
        Assert.Equal(2, await host.CountAsync("rejected_ticks"));
        Assert.Equal(103, (await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source))).Confirmed);
        await host.RestartAsync();
        await host.WriteAsync(batch);
        Assert.Equal(3, await host.CountAsync("ticks"));
        Assert.Equal(2, await host.CountAsync("rejected_ticks"));
        Assert.Equal(0, await host.CountAsync("pending_stream_batches"));
    }

    [Fact]
    public async Task Restart_between_first_commit_and_disk_handoff_recovers_the_original_conflict()
    {
        await postgres.ResetAsync();
        await using var host = new StorageHost(postgres, "Staged");
        await host.WriteAsync(Batch(Trade("100", 100)));
        var batch = Batch(Trade("101", 101), Trade("100", 100) with { Price = 12m });
        // Reserve the next destination name as a directory: fsync can succeed but publication cannot.
        var next = await host.NextTicketAsync();
        var block = Directory.CreateDirectory(Path.Combine(host.DeliveryDirectory, $"{next:D20}-{batch.CommandId:N}.batch"));
        try
        {
            var error = await Record.ExceptionAsync(() => host.AdmitAsync(batch));
            Assert.True(error is IOException or UnauthorizedAccessException);
            Assert.Equal(2, await host.CountAsync("ticks"));
            Assert.Equal(1, await host.CountAsync("pending_stream_batches"));
            Assert.Equal(0, await host.CountAsync("rejected_ticks"));
        }
        finally { block.Delete(); }
        await host.RestartAsync();
        await host.StartWritersAsync();
        await Eventually.HoldsAsync(async () => await host.CountAsync("pending_stream_batches") == 0, "disk handoff recovered after restart");
        Assert.Equal(1, await host.CountAsync("rejected_ticks"));
        Assert.Equal(101, (await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source))).Confirmed);
        Assert.Equal(10m, (await host.Queries.ExecuteAsync(new GetTickQuery(Source, "100")))!.Price);
        Assert.Equal(2, await host.CountAsync("ticks"));
    }

    [Fact]
    public async Task Staged_restart_after_second_commit_recovers_the_previous_batch_before_the_next_position()
    {
        await postgres.ResetAsync();
        await using var host = new StorageHost(postgres, "Staged");
        await host.WriteAsync(Batch(Trade("100",100)));
        var batch = Batch(Trade("102",102)) with { Rejected = [Rejected(101)] };
        await using (var scope = host.Services.CreateAsyncScope())
        {
            var module = scope.ServiceProvider.GetRequiredService<IStagedTicksModule>();
            await module.ExecuteAsync(new StoreTicksCommand(batch));
            await module.ExecuteAsync(new StoreRejectedCommand(batch.CommandId));
            Assert.Equal(1, await host.CountAsync("rejected_ticks"));
            Assert.Equal(1, await host.CountAsync("pending_stream_batches"));
            Assert.Equal(100, (await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source))).Confirmed);
        }
        await host.RestartAsync();
        await host.WriteAsync(Batch(Trade("103",103)));
        Assert.Equal(0, await host.CountAsync("pending_stream_batches"));
        Assert.Equal(103, (await host.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(Source))).Confirmed);
    }
}
