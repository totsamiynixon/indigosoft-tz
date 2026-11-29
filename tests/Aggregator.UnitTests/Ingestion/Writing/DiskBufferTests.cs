using Aggregator.Ingestion.Writing.Buffering;
using Aggregator.Modules.Ticks.Contracts;
using AwesomeAssertions;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aggregator.UnitTests.Ingestion.Writing;

public sealed class DiskBufferTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "tick-tests", Guid.NewGuid().ToString("N"));
    private readonly List<DiskBuffer> _opened = [];

    public void Dispose()
    {
        _opened.ForEach(b => b.Dispose());
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private DiskBuffer Open(long maxBytes = 1L << 30, long segmentBytes = 1L << 20)
    {
        var buffer = new DiskBuffer(
            Kit.Options(o =>
            {
                o.DiskBufferDirectory = _directory;
                o.DiskBufferMaxBytes = maxBytes;
                o.DiskBufferSegmentBytes = segmentBytes;
            }),
            NullLogger<DiskBuffer>.Instance);
        _opened.Add(buffer);
        return buffer;
    }

    private static async Task<string> TakeAndCommitAsync(DiskBuffer buffer)
    {
        var batch = await buffer.TakeAsync(CancellationToken.None);
        buffer.Commit(batch);
        return string.Join(",", batch.Command.Records.Select(r => r.TradeId));
    }

    [Fact]
    public async Task Restart_preserves_batch_identity_observations_and_rejected_sequences()
    {
        var fields = new TradeFields("BTCUSD", 1.5m, 10m, 12.0000001m, "b", "l", "");
        var first = Kit.Record("observation-1") with { Observation = fields };
        var batch = new TickBatch([first, first with { TradeId = "observation-2" }],
            [new RejectedRecord("deribit-btc-perpetual", "{bad", RejectReasonCodes.Malformed, "bad frame", Kit.T0) { TradeSequence = 102 }],
            new Dictionary<string, SequenceCheckpoint>()) { ValidatedAtUtc = Kit.T0 };
        var original = Open();
        Assert.True(original.TryAppend(batch));
        original.Dispose();

        var restored = Open();
        var pending = await restored.TakeAsync(CancellationToken.None);
        Assert.Equal(batch.CommandId, pending.Command.CommandId);
        Assert.Equal(batch.ValidatedAtUtc, pending.Command.ValidatedAtUtc);
        Assert.Equal(batch.Records.ToArray(), pending.Command.Records.ToArray());
        Assert.Equal(batch.Rejected.Single(), pending.Command.Rejected.Single());
        restored.Commit(pending);
        Assert.False(restored.HasPending);
    }

    [Fact]
    public async Task Entries_come_back_in_append_order_and_the_same_entry_is_returned_until_committed()
    {
        var buffer = Open();
        buffer.TryAppend(Kit.Batch("a", "b")).Should().Be(true);
        buffer.TryAppend(Kit.Batch("c")).Should().Be(true);

        var first = await buffer.TakeAsync(CancellationToken.None);
        var again = await buffer.TakeAsync(CancellationToken.None);
        again.Command.Records.Select(r => r.TradeId).Should().Equal(first.Command.Records.Select(r => r.TradeId));
        buffer.Commit(first);

        (await TakeAndCommitAsync(buffer)).Should().Be("c");
        buffer.HasPending.Should().BeFalse();
    }

    [Fact]
    public async Task A_segment_file_is_deleted_only_after_its_last_entry_was_committed()
    {
        var buffer = Open(segmentBytes: 1);
        buffer.TryAppend(Kit.Batch("a"));
        buffer.TryAppend(Kit.Batch("b"));
        Directory.GetFiles(_directory, "segment-*").Length.Should().Be(2);

        var first = await buffer.TakeAsync(CancellationToken.None);
        Directory.GetFiles(_directory, "segment-*").Length.Should().Be(2, "taking is not committing");
        buffer.Commit(first);
        Directory.GetFiles(_directory, "segment-*").Length.Should().Be(1);

        await TakeAndCommitAsync(buffer);
        Directory.GetFiles(_directory, "segment-*").Length.Should().Be(0);
        buffer.TotalBytes.Should().Be(0);
    }

    [Fact]
    public async Task Uncommitted_entries_survive_a_restart_in_order()
    {
        var buffer = Open(segmentBytes: 1);
        buffer.TryAppend(Kit.Batch("a"));
        buffer.TryAppend(Kit.Batch("b"));
        buffer.TryAppend(Kit.Batch("c"));
        await TakeAndCommitAsync(buffer);
        buffer.Dispose();

        var restarted = Open();

        (await TakeAndCommitAsync(restarted)).Should().Be("b");
        (await TakeAndCommitAsync(restarted)).Should().Be("c");
    }

    [Fact]
    public async Task A_torn_tail_entry_is_truncated_and_counted_and_complete_entries_survive()
    {
        var buffer = Open();
        buffer.TryAppend(Kit.Batch("a"));
        buffer.TryAppend(Kit.Batch("b"));
        buffer.TryAppend(Kit.Batch("c"));
        buffer.Dispose();
        var file = Directory.GetFiles(_directory, "segment-*").Single();
        var bytes = await File.ReadAllBytesAsync(file);
        await File.WriteAllBytesAsync(file, bytes[..^7]);

        var recovered = Open();

        (await TakeAndCommitAsync(recovered)).Should().Be("a");
        (await TakeAndCommitAsync(recovered)).Should().Be("b");
        recovered.HasPending.Should().BeFalse();
        recovered.TryAppend(Kit.Batch("d")).Should().Be(true);
        (await TakeAndCommitAsync(recovered)).Should().Be("d");
    }

    [Fact]
    public async Task A_corrupted_crc_drops_that_entry_but_keeps_the_earlier_ones()
    {
        var buffer = Open();
        buffer.TryAppend(Kit.Batch("a"));
        buffer.TryAppend(Kit.Batch("b"));
        buffer.Dispose();
        var file = Directory.GetFiles(_directory, "segment-*").Single();
        var bytes = await File.ReadAllBytesAsync(file);
        bytes[^3] ^= 0xFF;
        await File.WriteAllBytesAsync(file, bytes);

        var recovered = Open();

        (await TakeAndCommitAsync(recovered)).Should().Be("a");
        recovered.HasPending.Should().BeFalse();
    }

    [Fact]
    public async Task A_full_buffer_says_so_until_space_is_freed()
    {
        var buffer = Open(maxBytes: 1);
        buffer.TryAppend(Kit.Batch("a")).Should().Be(true, "an empty buffer always accepts one entry");
        buffer.TryAppend(Kit.Batch("b")).Should().BeFalse();

        await TakeAndCommitAsync(buffer);

        buffer.TryAppend(Kit.Batch("b")).Should().Be(true);
    }

    [Fact]
    public async Task Concurrent_appends_are_all_persisted()
    {
        var buffer = Open(segmentBytes: 4096);
        await Task.WhenAll(Enumerable.Range(0, 8).Select(t => Task.Run(() =>
        {
            for (var i = 0; i < 25; i++)
            {
                buffer.TryAppend(Kit.Batch($"{t}-{i}")).Should().Be(true);
            }
        })));

        var seen = new List<string>();
        while (buffer.HasPending)
        {
            seen.Add(await TakeAndCommitAsync(buffer));
        }

        seen.Should().HaveCount(200).And.OnlyHaveUniqueItems();
        Directory.GetFiles(_directory, "segment-*").Length.Should().Be(0);
    }

    [Fact]
    public async Task Waiting_for_an_entry_honours_cancellation()
    {
        var buffer = Open();
        using var cts = new CancellationTokenSource();
        var take = buffer.TakeAsync(cts.Token).AsTask();

        await cts.CancelAsync();

        await take.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
    }
}
