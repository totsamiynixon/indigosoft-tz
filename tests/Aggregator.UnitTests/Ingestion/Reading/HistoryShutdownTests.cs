using System.Text.Json;
using Aggregator.Core;
using Aggregator.Ingestion.Reading;
using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Aggregator.Integrations.Gamma;
using Aggregator.Integrations.Deribit;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.UnitTests.Ingestion.Reading.Fakes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;

namespace Aggregator.UnitTests.Ingestion.Reading;

public sealed class HistoryShutdownTests
{
    [Fact]
    public async Task Cancelled_archive_read_can_be_replayed_without_a_shutdown_loss()
    {
        const string id = "rest-retry";
        var rig = new ReaderRig(queueCapacity: 1);
        var admissions = new AdmissionCounter(id, rig.Log);
        var processor = new ItemProcessor(id, null, null!, null, rig.Queue,
            new LogThrottle(rig.Time, TimeSpan.FromSeconds(1)), rig.Log, admissions);
        using var counter = new MetricCollector<long>(ReaderMetrics.Abandoned);
        var first = ReadKit.Item(id, "1", null, null);
        var second = ReadKit.Item(id, "2", null, null);
        await processor.ProcessRecoveredAsync(first, default);
        using var polling = new CancellationTokenSource();
        var waiting = processor.ProcessRecoveredAsync(second, polling.Token).AsTask();
        Assert.False(waiting.IsCompleted);
        await polling.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        await rig.Queue.TakeAsync(1);
        await processor.ProcessRecoveredAsync(second, default);
        Assert.Equal("2", (await rig.Queue.TakeAsync(1)).Single().Record!.TradeId);
        admissions.Finish();
        Assert.Equal(0, counter.Total(id));
    }

    [Fact]
    public async Task Abort_counts_even_the_unforwarded_tail_of_a_multi_trade_frame()
    {
        const string id = "deribit-shutdown";
        const string pair = "BTC-PERPETUAL";
        var rig = new ReaderRig(queueCapacity: 1, configure: options => options.BackfillLiveBufferCapacity = 1);
        rig.Time.SetUtcNow(ReadKit.T0);
        var options = ReadKit.Options(id, provider =>
        {
            provider.Instruments = [pair];
            provider.MaxMessageBytes = 16_384;
        });
        var data = Enumerable.Range(1, 8).Select(n => new
        {
            instrument_name = pair, trade_id = n.ToString(), trade_seq = n,
            price = n == 8 ? -1 : n, amount = 10, timestamp = 1700000000000L
        });
        var frame = JsonSerializer.Serialize(new { jsonrpc = "2.0", method = "subscription",
            @params = new { channel = "trades.BTC-PERPETUAL.100ms", data } });
        rig.Connector.Script(id, Connect.To(new ScriptedSocket().Text(frame)));
        using var received = new MetricCollector<long>(AggregatorTelemetry.Received);
        using var abandoned = new MetricCollector<long>(ReaderMetrics.Abandoned);
        await using var reader = rig.Start(options, new DeribitProtocol(options));
        await ReadKit.EventuallyAsync(() => received.Total(id) == 7 && rig.Queue.Count == 1, "first trade queued");
        await reader.RequestStopAsync();
        await reader.AbortAsync();
        await reader.Completion.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal("1", Assert.Single(rig.Queue.Snapshot()).Record!.TradeId);
        Assert.Equal(7, abandoned.Total(id)); // Six more valid trades and one rejection.
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Full_queue_accounts_for_every_decoded_trade_including_partial_snapshots(bool abort)
    {
        var id = $"kraken-shutdown-{abort}";
        const string pair = "XBT/USD";
        var rig = new ReaderRig(queueCapacity: 1, configure: options => options.BackfillLiveBufferCapacity = 1);
        rig.Time.SetUtcNow(ReadKit.T0);
        rig.Ticks.ObservationTail = [new TradeFields(pair, 1, 1, 1700000000, "b", "l", "")];
        var options = ReadKit.Options(id, provider => provider.Instruments = [pair]);
        using var services = new ServiceCollection().AddLogging().AddGammaIntegration().BuildServiceProvider();
        var integration = (IHistoryIntegration)services.GetRequiredService<ProviderIntegrationRegistry>().Get("gamma");
        using var received = new MetricCollector<long>(AggregatorTelemetry.Received);
        using var abandoned = new MetricCollector<long>(ReaderMetrics.Abandoned);
        var socket = new ScriptedSocket();
        foreach (var prices in new[] { new[] { 1, 2, 3, 4 }, new[] { 5, 6 }, new[] { 7, 8 } })
        {
            var trades = prices.Select(p => new[] { p.ToString(), "1", "1700000000", "b", "l", "" });
            socket.Text(JsonSerializer.Serialize(new object[] { 1, trades, "trade", pair }));
        }
        rig.Connector.Script(id, Connect.To(socket));
        await using var reader = rig.Start(options, integration.CreateProtocol(options), history: integration);
        await ReadKit.EventuallyAsync(() => received.Total(id) == 8 && rig.Queue.Count == 1, "all three frames decoded");
        await reader.RequestStopAsync();

        if (abort)
            await reader.AbortAsync();
        else
            Assert.Equal(Enumerable.Range(2, 7).Select(n => (decimal)n),
                (await rig.Queue.TakeAsync(7)).Select(i => i.Record!.Price));

        await reader.Completion.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(abort ? 6 : 0, abandoned.Total(id));
        Assert.Equal(abort, rig.Log.Logged(141));
        if (abort) Assert.Equal(2m, Assert.Single(rig.Queue.Snapshot()).Record!.Price);
    }
}
