using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Writing;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Aggregator.UnitTests.Ingestion.Writing;

internal static class Kit
{
    public static readonly DateTimeOffset T0 = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    public static TickRecord Record(string tradeId, string provider = "p1", int volume = 10) =>
        new(provider, tradeId, "BTCUSD", 1.5m, volume, T0, T0);

    public static IngestItem Item(string tradeId, string provider = "p1", long? epoch = null, long? seq = null) =>
        new(provider, Record(tradeId, provider), null, epoch, seq);

    public static TickBatch Batch(params string[] tradeIds) =>
        new(tradeIds.Select(id => Record(id)).ToList(), [], new Dictionary<string, SequenceCheckpoint>());

    public static IOptions<WritingOptions> Options(Action<WritingOptions>? configure = null)
    {
        var options = new WritingOptions
        {
            QueueCapacity = 1000,
            MaxBatchSize = 500,
            MaxBatchDelay = TimeSpan.FromMilliseconds(200),
            DrainTimeout = TimeSpan.FromSeconds(20),
            DiskBufferAfter = TimeSpan.FromSeconds(2),
            DiskBufferDirectory = Path.Combine(Path.GetTempPath(), "tick-tests", Guid.NewGuid().ToString("N")),
        };
        configure?.Invoke(options);
        return Microsoft.Extensions.Options.Options.Create(options);
    }

    public static PostgresException Postgres(string sqlState) => new("test failure", "ERROR", "ERROR", sqlState);

    public static async Task YieldManyAsync(int times = 2000)
    {
        for (var i = 0; i < times; i++)
        {
            await Task.Yield();
        }
    }
}
