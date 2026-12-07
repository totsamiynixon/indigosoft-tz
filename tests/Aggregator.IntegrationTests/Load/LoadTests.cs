using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json;
using Aggregator.Core;
using Aggregator.Ingestion.Core;
using Aggregator.IntegrationTests.Coordination;
using Aggregator.IntegrationTests.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Aggregator.IntegrationTests.Load;

[Collection(PostgresCollection.Name)]
public sealed class LoadTests(PostgresFixture postgres, ITestOutputHelper output)
{
    [Fact(Explicit = true)]
    public async Task Sustained_load_drains_and_reconciles_with_Postgres()
    {
        var seconds = int.Parse(Environment.GetEnvironmentVariable("TICKS_LOAD_SECONDS") ?? "1800");
        Assert.InRange(seconds, 5, 86400);
        var root = new DirectoryInfo(AppContext.BaseDirectory);
        while (root is not null && !File.Exists(Path.Combine(root.FullName, "TickAggregator.slnx"))) root = root.Parent;
        if (root is null) throw new DirectoryNotFoundException("TickAggregator.slnx not found above the test output");
        var directory = Directory.CreateDirectory(Path.Combine(root.FullName, ".lab-runs", $"load-{Guid.NewGuid():N}"));
        var report = Path.Combine(directory.FullName, "samples.ndjson");
        output.WriteLine(report);
        void Record(object sample) => File.AppendAllText(report, JsonSerializer.Serialize(sample) + Environment.NewLine);
        Record(new { seconds, ratePerSource = 300, seed = 42, variant = "AtomicBatch" });

        await postgres.ResetAsync();
        await using var alpha = new SimulatorProcess();
        await using var deribit = new SimulatorProcess();
        await using var gamma = new SimulatorProcess();
        var providers = new[] { "alpha", "deribit", "gamma" };
        var addresses = await Task.WhenAll(new[] { alpha, deribit, gamma }.Select((sim, i) =>
            sim.StartAsync(providers[i], directory.FullName)));
        var args = new List<string> {
            "--urls=http://127.0.0.1:0", $"--contentRoot={Path.Combine(root.FullName, "src", "Aggregator")}",
            $"--ConnectionStrings:Ticks={postgres.ConnectionString}", "--Storage:Variant=AtomicBatch", "--Coordination:Mode=Single",
            $"--Ingestion:Writing:DiskBufferDirectory={Path.Combine(directory.FullName, "buffer")}", "--Logging:LogLevel:Default=Warning" };
        var paths = new[] { "/ws", "/ws/api/v2", "/" };
        for (var i = 0; i < addresses.Length; i++)
        {
            args.Add($"--Providers:{i}:WebSocketUrl={new UriBuilder(addresses[i]) { Scheme = "ws", Path = paths[i] }.Uri}");
            args.Add($"--Providers:{i}:RestUrl={addresses[i]}");
        }
        var totals = new ConcurrentDictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, subscriber) =>
        {
            if (instrument.Meter == AggregatorTelemetry.Meter && instrument.Name is
                "tick.received" or "tick.written" or "tick.duplicates" or "tick.lost" or "provider.items.abandoned")
                subscriber.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
            totals.AddOrUpdate(instrument.Name, value, (_, old) => old + value));
        listener.Start();
        await using var host = TickAggregatorApp.Build(args.ToArray());
        await using var source = postgres.CreateDataSource();
        async Task<Dictionary<string, long>> ReadCounts()
        {
            await using var query = source.CreateCommand("SELECT provider_id, count(*) FROM ticks.ticks GROUP BY provider_id");
            await using var reader = await query.ExecuteReaderAsync();
            var counts = new Dictionary<string, long>();
            while (await reader.ReadAsync()) counts.Add(reader.GetString(0), reader.GetInt64(1));
            return counts;
        }

        var queue = host.Services.GetRequiredService<IIngestionQueue>();
        using var process = Process.GetCurrentProcess();
        void Sample(double elapsedSeconds, Dictionary<string, long> rows)
        {
            process.Refresh();
            Record(new { elapsedSeconds, rssBytes = process.WorkingSet64, queueDepth = queue.Count, rows });
        }
        await host.StartAsync();
        double rowsPerSecond;
        try
        {
            await Eventually.HoldsAsync(async () => (await ReadCounts()).Count == 3, "all three sources warmed up");
            var previous = await ReadCounts();
            var baseline = previous.Values.Sum();
            var clock = Stopwatch.StartNew();
            Sample(0, previous);
            var duration = TimeSpan.FromSeconds(seconds);
            for (var remaining = duration; remaining > TimeSpan.Zero; remaining = duration - clock.Elapsed)
            {
                var interval = remaining > TimeSpan.FromSeconds(11) ? TimeSpan.FromSeconds(10) : remaining;
                await Task.Delay(interval, TestContext.Current.CancellationToken);
                var counts = await ReadCounts();
                Sample(clock.Elapsed.TotalSeconds, counts);
                foreach (var (provider, count) in previous)
                    Assert.True(counts[provider] > count, $"{provider} stopped advancing; see {report}");
                previous = counts;
            }
            rowsPerSecond = (previous.Values.Sum() - baseline) / clock.Elapsed.TotalSeconds;
        }
        finally { await host.StopAsync(); }

        var final = await ReadCounts();
        var rows = final.Values.Sum();
        Record(new { rowsPerSecond, final, totals, queueDepthAfterStop = queue.Count });
        Assert.True(rowsPerSecond >= 500, $"Measured {rowsPerSecond:F1} rows/s; see {report}");
        Assert.Equal(0, queue.Count);
        Assert.Equal(0, totals.GetValueOrDefault("tick.lost"));
        Assert.Equal(0, totals.GetValueOrDefault("provider.items.abandoned"));
        Assert.Equal(rows, totals["tick.written"]);
        Assert.Equal(totals["tick.received"], rows + totals.GetValueOrDefault("tick.duplicates"));
    }
}
