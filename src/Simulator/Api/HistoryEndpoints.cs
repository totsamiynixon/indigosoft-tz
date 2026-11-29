using System.Globalization;
using Simulator.Protocols;
using Simulator.Streaming;

namespace Simulator.Api;

internal static class HistoryEndpoints
{
    public static void MapBinance(IEndpointRouteBuilder app, IProviderProtocol protocol)
    {
        app.MapGet("/api/v3/exchangeInfo", (HttpContext ctx, HistoryQuota quota) =>
            quota.Binance(ctx, 20) ?? Results.Ok(new { rateLimits = new[] { new { rateLimitType = "REQUEST_WEIGHT", interval = "MINUTE", intervalNum = 1, limit = 6000 } } }));
        app.MapGet("/api/v3/historicalTrades", (HttpContext ctx, HistoryQuota quota, StreamHub hub, string symbol, long? fromId, int? limit) =>
        {
            if (quota.Binance(ctx, 25) is { } refused) return refused;
            if (!protocol.Markets.Contains(symbol) || limit is < 1 or > 1000 || fromId < 0) return Results.BadRequest();
            var page = hub.ReadHistory(symbol, fromId is null, r => fromId is null || r.TradeId >= fromId, limit ?? 500);
            if (fromId is null) Array.Reverse(page);
            return Results.Ok(page.Select(r => new { id = r.TradeId, price = Number(r.Price), qty = Number(r.Volume),
                time = r.TradedAt.ToUnixTimeMilliseconds(), quoteQty = Number(r.Price * r.Volume), isBuyerMaker = r.TradeId % 2 == 0, isBestMatch = true }));
        });
    }

    public static void MapDeribit(IEndpointRouteBuilder app, IProviderProtocol protocol)
    {
        app.MapGet("/api/v2/public/get_last_trades_by_instrument", (HttpContext ctx, HistoryQuota quota, StreamHub hub,
            string instrument_name, long? start_seq, long? end_seq, string? sorting, int? count) =>
        {
            if (quota.Deribit(ctx) is { } refused) return refused;
            if (!protocol.Markets.Contains(instrument_name) || count is < 1 or > 1000 || start_seq < 0 || end_seq < start_seq ||
                sorting is not (null or "asc" or "desc" or "default")) return Results.BadRequest();
            var size = count ?? 10;
            var rows = hub.ReadSequencedHistory(instrument_name, start_seq, end_seq, sorting == "asc", size + 1);
            return Results.Ok(new { jsonrpc = "2.0", result = new { trades = rows.Take(size).Select(DeribitProtocol.WireTrade), has_more = rows.Length > size } });
        });
    }

    public static void MapKraken(IEndpointRouteBuilder app, IProviderProtocol protocol)
    {
        app.MapGet("/0/public/Trades", (HttpContext ctx, HistoryQuota quota, StreamHub hub, string pair, long? since, int? count) =>
        {
            var market = protocol.Markets.FirstOrDefault(p => p == pair || p.Replace("/", "", StringComparison.Ordinal) == pair);
            if (market is null || count is < 1 or > 1000) return Results.BadRequest();
            if (quota.Kraken(ctx, market) is { } refused) return refused;
            var page = hub.ReadHistory(market, since is null, r => since is null || r.HistoryCursor > since, count ?? 1000);
            if (since is null) Array.Reverse(page);
            var last = page.Length > 0 ? page[^1].HistoryCursor : since.GetValueOrDefault();
            return Results.Ok(new { error = Array.Empty<string>(), result = new Dictionary<string, object>
            {
                ["last"] = last.ToString(CultureInfo.InvariantCulture),
                [pair] = page.Select(r => new object[] { Number(r.Price), Number(r.Volume), (r.TradedAt.UtcTicks - DateTime.UnixEpoch.Ticks) / 10_000_000m,
                    r.TradeId % 2 == 0 ? "b" : "s", r.TradeId % 3 == 0 ? "l" : "m", "", r.TradeId })
            } });
        });
    }

    private static string Number(decimal value) => value.ToString(CultureInfo.InvariantCulture);
}
