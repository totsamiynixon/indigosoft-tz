using System.Diagnostics;
using Aggregator.Ingestion.Core;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Logging.Testing;

namespace Aggregator.UnitTests.Ingestion.Reading;

internal static class ReadKit
{
    private static readonly TimeSpan SafetyNet = TimeSpan.FromSeconds(10);

    public static readonly DateTimeOffset T0 = new(2026, 11, 27, 12, 0, 0, TimeSpan.Zero);

    public static TickRecord Record(string providerId, string tradeId, decimal price = 1.5m, DateTimeOffset? receivedAt = null) =>
        new(providerId, tradeId, "BTCUSD", price, 1m, T0, receivedAt ?? T0);

    public static ParsedItem Item(string providerId, string tradeId, long? epoch, long? seq) =>
        new(epoch, seq, Record(providerId, tradeId), null);

    public static ProviderOptions Options(string id, Action<ProviderOptions>? configure = null)
    {
        var options = new ProviderOptions
        {
            Id = id,
            Type = "test",
            WebSocketUrl = new Uri("ws://localhost/ws"),
            ConnectTimeout = TimeSpan.FromSeconds(5),
            IdleTimeout = TimeSpan.FromSeconds(10),
            MaxMessageBytes = 1024,
        };
        configure?.Invoke(options);
        return options;
    }

    /// <summary>Waits for work done on other threads (never used to measure time: the clock is fake).</summary>
    public static async Task EventuallyAsync(Func<bool> condition, string what)
    {
        var watch = Stopwatch.StartNew();
        while (!condition())
        {
            if (watch.Elapsed > SafetyNet)
            {
                throw new TimeoutException($"Timed out waiting for: {what}.");
            }

            await Task.Yield();
        }
    }

    public static long Total(this MetricCollector<long> collector, string providerId) =>
        collector.GetMeasurementSnapshot()
            .Where(m => m.Tags.TryGetValue("provider", out var tag) && Equals(tag, providerId))
            .Sum(m => m.Value);

    public static IEnumerable<string?> TradeIds(this IEnumerable<IngestItem> items) => items.Select(i => i.Record?.TradeId);

    public static bool Logged(this FakeLogger logger, int eventId) =>
        logger.Collector.GetSnapshot().Any(r => r.Id.Id == eventId);
}
