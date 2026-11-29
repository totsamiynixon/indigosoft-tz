using System.Text.Json;
using Simulator.Model;

namespace Simulator.Protocols;

internal sealed class DeribitProtocol : ProtocolBase
{
    private const string Channel = "trades.BTC-PERPETUAL.100ms";
    public override string WebSocketPath => "/ws/api/v2";
    public override string[] Markets { get; } = ["BTC-PERPETUAL"];

    protected override Subscription? Subscribe(JsonElement root) =>
        root.GetProperty("jsonrpc").GetString() == "2.0" && root.GetProperty("method").GetString() == "public/subscribe"
        && Strings(root.GetProperty("params").GetProperty("channels")) is [Channel]
            ? new Subscription(Markets, root.GetProperty("id").Clone()) : null;

    public override Frame? Acknowledge(Subscription request) => Json(new { jsonrpc = "2.0", id = request.RequestId, result = new[] { Channel } });

    public Frame TooManyRequests(Subscription request) =>
        Json(new { jsonrpc = "2.0", id = request.RequestId, error = new { code = 10028, message = "too_many_requests" } });

    public override Frame Live(MarketTick record) => LiveBatch([record]);

    public Frame LiveBatch(IEnumerable<MarketTick> records) => Json(new
    {
        jsonrpc = "2.0", method = "subscription", @params = new { channel = Channel, data = records.Select(WireTrade) }
    });

    public static object WireTrade(MarketTick tick) => new
    {
        instrument_name = tick.Ticker, trade_seq = tick.TradeSequence, trade_id = $"BTC-{tick.TradeId}",
        timestamp = tick.TradedAt.ToUnixTimeMilliseconds(), amount = tick.Volume, price = tick.Price,
        direction = tick.TradeId % 2 == 0 ? "buy" : "sell",
        tick_direction = tick.TradeId % 4, index_price = tick.Price, mark_price = tick.Price
    };
}
