using Microsoft.AspNetCore.Builder;
using System.Collections.Concurrent;
using System.Net.WebSockets;
using Aggregator.IntegrationTests.Coordination;
using Aggregator.IntegrationTests.Infrastructure;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Microsoft.AspNetCore.Http;
using Xunit;

namespace Aggregator.IntegrationTests.Exchanges;

[Collection(PostgresCollection.Name)]
public sealed class ExchangeWireTests(PostgresFixture postgres)
{
    [Fact]
    public async Task Binance_trade_ids_are_scoped_to_a_symbol_and_survive_redelivery()
    {
        await postgres.ResetAsync();
        await using var server = new ScriptedExchange(async (socket, _, ct) =>
        {
            foreach (var (symbol, id) in new[] { ("BTCUSDT", 7), ("ETHUSDT", 7), ("BTCUSDT", 8), ("BTCUSDT", 7) })
                await ScriptedExchange.SendAsync(socket, new { e = "trade", s = symbol, t = id, p = "10", q = "1", E = 1700000000000L, T = 1700000000000L }, ct);
        });
        await server.StartAsync(postgres, "alpha", "alpha", "BTCUSDT", "ETHUSDT");
        var search = new SearchTicksQuery("alpha");
        await Eventually.HoldsAsync(async () => (await server.Queries.ExecuteAsync(search)).Items.Count == 3, "three distinct Binance keys");
        var trades = (await server.Queries.ExecuteAsync(search)).Items;
        Assert.Equal(2, trades.Count(t => t.Ticker == "BTCUSDT"));
        Assert.Single(trades, t => t.Ticker == "ETHUSDT");
        Assert.Equal("SUBSCRIBE", server.Subscriptions.First().GetProperty("method").GetString());
    }

    [Fact]
    public async Task Kraken_snapshots_overlap_the_pending_tail_of_each_pair_and_identical_live_trades_remain_distinct()
    {
        await postgres.ResetAsync();
        await using var server = new ScriptedExchange(async (socket, session, ct) =>
        {
            async Task Trades(string pair, params int[] prices)
            {
                var rows = prices.Select(p => new[] { p.ToString(), "1", "1700000000.1234567", "b", "l", "" });
                await ScriptedExchange.SendAsync(socket, new object[] { 1, rows, "trade", pair }, ct);
            }
            await ScriptedExchange.SendAsync(socket, new { @event = "heartbeat" }, ct);
            if (session == 1)
            {
                await Trades("XBT/USD", 1, 2, 2);
                await Trades("ETH/USD", 8);
                await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "reconnect", ct);
            }
            else
            {
                await Trades("ETH/USD", 8, 9);
                await Trades("XBT/USD", 2, 2, 3, 3);
                await Trades("XBT/USD", 3, 3);
            }
        });
        await server.StartAsync(postgres, "gamma", "gamma", "XBT/USD", "ETH/USD");
        var search = new SearchTicksQuery("gamma");
        await Eventually.HoldsAsync(async () => (await server.Queries.ExecuteAsync(search)).Items.Count >= 9, "both snapshots and live");
        var ticks = (await server.Queries.ExecuteAsync(search)).Items;
        Assert.Equal(9, ticks.Select(t => t.TradeId).Distinct().Count());
        var btc = await server.Queries.ExecuteAsync(new GetObservationTailQuery("gamma", "XBT/USD", 50));
        Assert.Equal(new decimal[] { 1, 2, 2, 3, 3, 3, 3 }, btc.Select(t => t.Price));
        Assert.All(btc, row => Assert.Equal(1700000000.1234567m, row.ExchangeTime));
        var eth = await server.Queries.ExecuteAsync(new GetObservationTailQuery("gamma", "ETH/USD", 50));
        Assert.Equal(new decimal[] { 8, 9 }, eth.Select(t => t.Price));
    }

    [Fact]
    public async Task Deribit_retries_unavailable_pages_and_fills_more_than_a_thousand_missing_positions()
    {
        await postgres.ResetAsync();
        const string source = "deribit-btc-perpetual";
        const string channel = "trades.BTC-PERPETUAL.100ms";
        var ranges = new ConcurrentQueue<(long First, long Last)>();
        var calls = 0;
        static object Trade(long n) => new { instrument_name = "BTC-PERPETUAL", trade_id = $"btc-{n + 9000}",
            trade_seq = n, timestamp = 1700000000000L, price = n == 105 ? -1 : 10, amount = 10 };
        await using var server = new ScriptedExchange(async (socket, _, ct) =>
        {
            await ScriptedExchange.SendAsync(socket, new { jsonrpc = "2.0", method = "subscription",
                @params = new { channel, data = new[] { Trade(100), Trade(1103) } } }, ct);
        }, app => app.MapGet("/api/v2/public/get_last_trades_by_instrument", (HttpContext context) =>
        {
            var q = context.Request.Query;
            if (!q.ContainsKey("start_seq")) return Results.Json(new { result = new { trades = Array.Empty<object>(), has_more = false } });
            var first = long.Parse(q["start_seq"].ToString());
            var last = long.Parse(q["end_seq"].ToString());
            ranges.Enqueue((first, last));
            if (first == 100 && last == 100)
                return Results.Json(new { result = new { trades = new[] { Trade(100) }, has_more = false } });
            var attempt = Interlocked.Increment(ref calls);
            if (attempt == 1) return Results.StatusCode(503);
            if (attempt == 2)
            {
                context.Response.Headers.RetryAfter = "1";
                return Results.StatusCode(429);
            }
            var count = (int)Math.Min(last - first + 1, int.Parse(q["count"].ToString()));
            return Results.Json(new { result = new { trades = Enumerable.Range(0, count).Select(i => Trade(first + i)),
                has_more = first + count <= last } });
        }));
        await server.StartAsync(postgres, "deribit", source, "BTC-PERPETUAL");
        await Eventually.HoldsAsync(async () => (await server.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(source))).Confirmed == 1103,
            "all pages committed including the quarantined sequence");
        Assert.All(ranges, page => Assert.InRange(page.First, 100, 1102));
        Assert.Contains(ranges, page => page.First > 101);
        Assert.True(calls >= 4);
        var position = await server.Queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(source));
        Assert.Empty(position.Missing);
        Assert.Equal(100, position.CollectionStart);
        Assert.Null(await server.Queries.ExecuteAsync(new GetTickQuery(source, "btc-9105")));
        Assert.Equal(channel, server.Subscriptions.First().GetProperty("params").GetProperty("channels")[0].GetString());
    }
}
