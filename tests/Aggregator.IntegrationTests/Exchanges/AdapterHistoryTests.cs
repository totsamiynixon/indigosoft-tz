using System.Collections.Concurrent;
using System.Net.WebSockets;
using Aggregator.IntegrationTests.Coordination;
using Aggregator.IntegrationTests.Infrastructure;
using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Xunit;

namespace Aggregator.IntegrationTests.Exchanges;

[Collection(PostgresCollection.Name)]
public sealed class AdapterHistoryTests(PostgresFixture postgres)
{
    [Fact]
    public async Task Registered_fourth_exchange_recovers_a_missing_trade_before_live_resumes()
    {
        await postgres.ResetAsync();
        var anchors = new ConcurrentQueue<string>();
        static object Trade(int n) => new { symbol = "DEMO", number = n, ms = 1700000000000L + n };
        await using var server = new ScriptedExchange(async (socket, session, ct) =>
        {
            await ScriptedExchange.SendAsync(socket, Trade(session == 1 ? 1 : 3), ct);
            if (session == 1) await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "reconnect", ct);
        }, app => app.MapGet("/archive", (string after) =>
        {
            anchors.Enqueue(after);
            return Results.Json(Trade(2));
        }), services => services.AddProviderIntegration<ArchiveIntegration>());

        await server.StartAsync(postgres, "archive", "fourth", "DEMO");
        var query = new SearchTicksQuery("fourth");
        await Eventually.HoldsAsync(async () => (await server.Queries.ExecuteAsync(query)).Items.Count == 3, "WS and archive trades");
        Assert.Equal(["4:DEMO:1"], anchors.ToArray());
        Assert.Equal(["4:DEMO:1", "4:DEMO:2", "4:DEMO:3"],
            (await server.Queries.ExecuteAsync(query)).Items.Select(t => t.TradeId).Order().ToArray());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Binance_history_uses_the_last_accepted_key_and_deduplicates_the_live_boundary(bool unavailable)
    {
        await postgres.ResetAsync();
        const string symbol = "BTCUSDT";
        var pages = new ConcurrentQueue<long>();
        var requests = 0;
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var server = new ScriptedExchange(async (socket, session, ct) =>
        {
            var id = session == 1 ? 10 : 12;
            await ScriptedExchange.SendAsync(socket, new { e = "trade", s = symbol, t = id, p = "10", q = "1",
                E = 1700000000000L + id, T = 1700000000000L + id }, ct);
            if (session == 1) await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "reconnect", ct);
        }, app =>
        {
            app.MapGet("/api/v3/exchangeInfo", () => Results.Json(new { rateLimits = new[] {
                new { rateLimitType = "REQUEST_WEIGHT", interval = "MINUTE", intervalNum = 1, limit = 6000 } } }));
            app.MapGet("/api/v3/historicalTrades", (long fromId, HttpContext context) =>
            {
                pages.Enqueue(fromId);
                if (unavailable && !resume.Task.IsCompleted) return Results.StatusCode(503);
                if (Interlocked.Increment(ref requests) == 1)
                {
                    context.Response.Headers.RetryAfter = "1";
                    return Results.StatusCode(429);
                }
                return Results.Json(Enumerable.Range(10, 3).Where(id => id >= fromId)
                    .Select(id => new { id, price = "10", qty = "1", time = 1700000000000L + id }));
            });
        });
        await server.StartAsync(postgres, "alpha", "alpha", symbol);
        var query = new SearchTicksQuery("alpha");
        if (unavailable)
        {
            await Eventually.HoldsAsync(async () => !pages.IsEmpty && await server.Queries.ExecuteAsync(new GetTickQuery("alpha", "7:BTCUSDT:12")) is not null, "live trade while REST returns 503");
            Assert.Null(await server.Queries.ExecuteAsync(new GetTickQuery("alpha", "7:BTCUSDT:11")));
            resume.SetResult();
        }
        await Eventually.HoldsAsync(async () => (await server.Queries.ExecuteAsync(query)).Items.Count == 3, "Binance REST fills trade 11");
        Assert.True(pages.Count(id => id == 10) >= 2);
        Assert.NotNull(await server.Queries.ExecuteAsync(new GetTickQuery("alpha", "7:BTCUSDT:11")));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Kraken_history_retries_the_same_page_and_continues_live(bool malformed, bool persistent)
    {
        await postgres.ResetAsync();
        const long epoch = 1700000000;
        var requests = new ConcurrentQueue<(string Pair, long Since)>();
        await using var server = new ScriptedExchange(async (socket, session, ct) =>
        {
            var n = session == 1 ? 1 : 3;
            var rows = new[] { new[] { n.ToString(), "1", (epoch + n).ToString(), "b", "l", "" } };
            await ScriptedExchange.SendAsync(socket, new object[] { 1, rows, "trade", "XBT/USD" }, ct);
            if (session == 1) await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "reconnect", ct);
            else await ScriptedExchange.SendAsync(socket, new object[] { 1, new[] { new[] { "4", "1", (epoch + 4).ToString(), "b", "l", "" } }, "trade", "XBT/USD" }, ct);
        }, app => app.MapGet("/0/public/Trades", (string pair, long since) =>
        {
            requests.Enqueue((pair, since));
            if (requests.Count == 1 || persistent)
            {
                if (!malformed) return Results.Json(new { error = new[] { "EService:Unavailable" } });
                return Results.Json(new { error = Array.Empty<string>(), result = new { last = "999",
                    XBTUSD = new object[][] { ["2", "1", epoch + 2, "b", "l", ""], ["2"] } } });
            }
            return Results.Json(new { error = Array.Empty<string>(), result = new { last = "3",
                XBTUSD = Enumerable.Range(1, 3).Select(n => new object[] { n.ToString(), "1", epoch + n, "b", "l", "" }) } });
        }));
        await server.StartAsync(postgres, "gamma", "gamma", "XBT/USD");
        var query = new GetObservationTailQuery("gamma", "XBT/USD", 50);
        await Eventually.HoldsAsync(async () => (await server.Queries.ExecuteAsync(query)).Any(t => t.Price == 4), "live trade after REST recovery");
        Assert.Equal(persistent ? 3 : 2, requests.Count);
        Assert.All(requests, request => Assert.Equal(("XBTUSD", (epoch + 1) * 1_000_000_000L - 1), request));
        Assert.Equal(persistent ? new decimal[] { 1, 3, 4 } : [1, 2, 3, 4], (await server.Queries.ExecuteAsync(query)).Select(t => t.Price));
    }
}
