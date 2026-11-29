using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net.WebSockets;
using Aggregator.IntegrationTests.Infrastructure;
using Aggregator.IntegrationTests.Coordination;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Npgsql;
using Xunit;

namespace Aggregator.IntegrationTests.Exchanges;

[Collection(PostgresCollection.Name)]
public sealed class BinanceCrashRecoveryTests(PostgresFixture postgres)
{
    [Theory]
    [InlineData("AtomicBatch", "ticks", false)]
    [InlineData("BatchWithStatus", "ticks_results", false)]
    [InlineData("Staged", "ticks_staged", false)]
    [InlineData("AtomicBatch", "ticks", true)]
    [InlineData("BatchWithStatus", "ticks_results", true)]
    [InlineData("Staged", "ticks_staged", true)]
    public async Task Restart_preserves_unconfirmed_archive_pages(string variant, string schema, bool blockConflict)
    {
        await postgres.ResetAsync();
        var archiveAvailable = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sessions = 0;
        var serveConflict = 0;
        var failedPages = new ConcurrentDictionary<string, long>();
        var markets = new Dictionary<string, int> { ["BTCUSDT"] = 10, ["ETHUSDT"] = 100 };
        await using var exchange = WebApplication.CreateBuilder(["--urls=http://127.0.0.1:0"]).Build();
        exchange.UseWebSockets();
        exchange.MapGet("/api/v3/exchangeInfo", () => Results.Json(new { rateLimits = new[] {
            new { rateLimitType = "REQUEST_WEIGHT", interval = "MINUTE", intervalNum = 1, limit = 6000 } } }));
        exchange.MapGet("/api/v3/historicalTrades", (string symbol, long fromId) =>
        {
            if (!archiveAvailable.Task.IsCompleted && Volatile.Read(ref serveConflict) == 0)
            {
                failedPages[symbol] = fromId;
                return Results.StatusCode(503);
            }
            return Results.Json(Enumerable.Range(markets[symbol], 6).Where(id => id >= fromId && (Volatile.Read(ref serveConflict) == 0 || id == markets[symbol] || id == markets[symbol] + 3))
                .Select(id => new { id, price = blockConflict && id == markets[symbol] ? "11" : "10", qty = "1", time = 1700000000000L + id }));
        });
        exchange.Map("/ws", async context =>
        {
            using var ws = await context.WebSockets.AcceptWebSocketAsync();
            var ct = context.RequestAborted;
            var buffer = new byte[2048];
            await ws.ReceiveAsync(buffer.AsMemory(), ct);
            var session = Interlocked.Increment(ref sessions);
            foreach (var (symbol, first) in markets)
            {
                var id = first + (session == 1 ? 0 : session == 2 ? 3 : 5);
                await ScriptedExchange.SendAsync(ws, new { e = "trade", s = symbol, t = id, p = "10", q = "1",
                    T = 1700000000000L + id, E = 1700000000000L + id }, ct);
            }
            if (blockConflict && session == 1)
            {
                foreach (var (symbol, id) in markets)
                    await ScriptedExchange.SendAsync(ws, new { e = "trade", s = symbol, t = id, p = "12", q = "1",
                        T = 1700000000000L + id, E = 1700000000000L + id }, ct);
            }
            if (session == 1) await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "reconnect", ct);
            else await ws.ReceiveAsync(buffer.AsMemory(), ct);
        });
        await exchange.StartAsync();
        var directory = Directory.CreateTempSubdirectory("binance-crash-");
        await using var db = postgres.CreateDataSource();
        try
        {
            var quarantine = variant == "BatchWithStatus" ? "ingest_results" : "rejected_ticks";
            await using var gate = await db.OpenConnectionAsync();
            using (var first = Start())
            {
                try
                {
                    await Eventually.HoldsAsync(async () => failedPages.Count > 0 && await Count("ticks") == 4 &&
                        await Count("binance_recovery", "from_id IN (10,100)") == 2, "live ahead of both blocked archives");
                    if (blockConflict)
                    {
                        await Eventually.HoldsAsync(async () => await Count(quarantine,
                            "reason_code='conflict' AND (raw_payload::jsonb->>'Price')::numeric=12") == 2,
                            "another version of the same keys already quarantined");
                        // The trigger waits after the writer identifies the conflict, before it can commit it.
                        await using var install = gate.CreateCommand();
                        install.CommandText = $"""
                            CREATE OR REPLACE FUNCTION {schema}.pause_conflict() RETURNS trigger LANGUAGE plpgsql AS
                            $gate$ BEGIN PERFORM pg_advisory_xact_lock(849321); RETURN NEW; END; $gate$;
                            CREATE TRIGGER pause_conflict BEFORE INSERT ON {schema}.{quarantine}
                              FOR EACH ROW WHEN (NEW.reason_code='conflict') EXECUTE FUNCTION {schema}.pause_conflict();
                            SELECT pg_advisory_lock(849321);
                            """;
                        await install.ExecuteNonQueryAsync();
                        Volatile.Write(ref serveConflict, 1);
                        await Eventually.HoldsAsync(async () =>
                        {
                            await using var waiting = db.CreateCommand("SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND objid=849321 AND NOT granted)");
                            return (bool)(await waiting.ExecuteScalarAsync())!;
                        }, "writer blocked before quarantine commit");
                        Assert.Equal(2, await Count("binance_recovery", "from_id IN (10,100)"));
                    }
                }
                finally { await KillAsync(first); }
            }
            if (blockConflict)
            {
                Volatile.Write(ref serveConflict, 0);
                await using var release = gate.CreateCommand();
                release.CommandText = $"SELECT pg_advisory_unlock(849321); DROP TRIGGER pause_conflict ON {schema}.{quarantine}";
                await release.ExecuteNonQueryAsync();
            }
            using var restarted = Start();
            try
            {
                await Eventually.HoldsAsync(async () => await Count("ticks") == 6 &&
                    await Count("binance_recovery", "from_id IN (10,100)") == 2, "new live trades while REST still returns 503");
                archiveAvailable.SetResult();
                await Eventually.HoldsAsync(async () => await Count("binance_recovery") == 0 && await Count("ticks") == 12,
                    "all twelve distinct trades committed and both recovery markers cleared");
                if (blockConflict)
                {
                    Assert.Equal(2, await Count(quarantine, "reason_code='conflict' AND (raw_payload::jsonb->>'Price')::numeric=11"));
                    Assert.Equal(2, await Count("ticks", "trade_id IN ('7:BTCUSDT:10','7:ETHUSDT:100') AND price=10"));
                }
                foreach (var (symbol, first) in markets)
                {
                    await using var check = db.CreateCommand($"SELECT trade_id FROM {schema}.ticks WHERE ticker=@symbol");
                    check.Parameters.AddWithValue("symbol", symbol);
                    await using var reader = await check.ExecuteReaderAsync();
                    var keys = new HashSet<string>();
                    while (await reader.ReadAsync()) keys.Add(reader.GetString(0));
                    Assert.True(keys.SetEquals(Enumerable.Range(first, 6).Select(id => $"{symbol.Length}:{symbol}:{id}")));
                }
            }
            finally { await KillAsync(restarted); }
        }
        finally
        {
            await exchange.StopAsync();
            directory.Delete(true);
        }

        Process Start()
        {
            var url = new Uri(exchange.Urls.Single());
            var start = new ProcessStartInfo("dotnet") { WorkingDirectory = directory.FullName, UseShellExecute = false, CreateNoWindow = true };
            start.Environment["ConnectionStrings__Ticks"] = postgres.ConnectionString;
            foreach (var arg in new[] { Path.Combine(AppContext.BaseDirectory, "Aggregator.dll"), "--urls=http://127.0.0.1:0",
                "--Storage:Variant=" + variant, "--Providers:0:Id=alpha", "--Providers:0:Type=alpha",
                "--Providers:0:WebSocketUrl=" + new UriBuilder(url) { Scheme = "ws", Path = "/ws" }.Uri,
                "--Providers:0:RestUrl=" + url, "--Providers:0:Instruments:0=BTCUSDT", "--Providers:0:Instruments:1=ETHUSDT",
                "--Ingestion:Reading:HistoryPollInterval=00:00:00.100", "--Logging:LogLevel:Default=Warning" })
                start.ArgumentList.Add(arg);
            return Process.Start(start)!;
        }

        async Task<long> Count(string table, string predicate = "true")
        {
            await using var query = db.CreateCommand($"SELECT count(*) FROM {schema}.{table} WHERE {predicate}");
            return (long)(await query.ExecuteScalarAsync())!;
        }
    }

    private static async Task KillAsync(Process process)
    {
        if (!process.HasExited) process.Kill(entireProcessTree: true);
        await process.WaitForExitAsync();
    }
}
