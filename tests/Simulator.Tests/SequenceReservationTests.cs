using System.Globalization;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;

namespace Simulator.Tests;

public sealed class SequenceReservationTests
{
    [Fact]
    public async Task Deribit_retries_a_failed_reservation_and_resumes_after_restart()
    {
        var directory = Directory.CreateTempSubdirectory();
        var path = Path.Combine(directory.FullName, "BTC-PERPETUAL.seq");
        var pending = path + ".new";
        try
        {
            await File.WriteAllTextAsync(path, "700");
            // Windows denies the atomic replacement while a reader does not share delete access.
            // On Unix a directory at the staging path denies the preceding write.
            using var held = OperatingSystem.IsWindows() ? File.Open(path, FileMode.Open, FileAccess.Read, FileShare.Read) : null;
            if (held is null) Directory.CreateDirectory(pending);
            await using (var first = Build(directory))
            {
                await first.StartAsync();
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
                while (!File.Exists(path + ".lock")) await Task.Delay(20, timeout.Token);
                using var client = new HttpClient { BaseAddress = new Uri(first.Urls.Single()) };
                Assert.Empty(await ReadSequencesAsync(client, timeout.Token));
                Assert.Equal("700", await File.ReadAllTextAsync(path, timeout.Token));
                if (held is null) Directory.Delete(pending);
                else held.Dispose();
                var trades = await WaitForTradesAsync(client, timeout.Token);
                Assert.Equal(Enumerable.Range(701, trades.Length).Select(n => (long)n), trades);
                await first.StopAsync(timeout.Token);
            }

            var highWater = long.Parse(await File.ReadAllTextAsync(path), CultureInfo.InvariantCulture);
            await using var restarted = Build(directory);
            await restarted.StartAsync();
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            using var afterRestart = new HttpClient { BaseAddress = new Uri(restarted.Urls.Single()) };
            var next = await WaitForTradesAsync(afterRestart, deadline.Token);
            Assert.Equal(Enumerable.Range(1, next.Length).Select(offset => highWater + offset), next);
            await restarted.StopAsync(deadline.Token);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static WebApplication Build(DirectoryInfo directory) => SimulatorApp.Build([
        "--Provider:Type=deribit", "--urls=http://127.0.0.1:0", "--Rate=50",
        "--StateDirectory=" + directory.FullName, "--Logging:LogLevel:Default=Warning"]);

    private static async Task<long[]> WaitForTradesAsync(HttpClient client, CancellationToken ct)
    {
        while (true)
        {
            var trades = await ReadSequencesAsync(client, ct);
            if (trades.Length >= 2) return trades;
            await Task.Delay(100, ct);
        }
    }

    private static async Task<long[]> ReadSequencesAsync(HttpClient client, CancellationToken ct)
    {
        const string path = "/api/v2/public/get_last_trades_by_instrument?instrument_name=BTC-PERPETUAL&sorting=asc&count=1000";
        using var page = JsonDocument.Parse(await client.GetStringAsync(path, ct));
        return page.RootElement.GetProperty("result").GetProperty("trades").EnumerateArray()
            .Select(trade => trade.GetProperty("trade_seq").GetInt64()).ToArray();
    }
}
