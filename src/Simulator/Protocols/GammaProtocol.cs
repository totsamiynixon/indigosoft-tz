using System.Text.Json;
using Simulator.Model;

namespace Simulator.Protocols;

internal sealed class GammaProtocol : ProtocolBase
{
    public override string WebSocketPath => "/";
    public override string[] Markets { get; } = ["XBT/USD", "ETH/USD", "SOL/USD"];
    public override Frame? Heartbeat { get; } = Json(new { @event = "heartbeat" });

    protected override Subscription? Subscribe(JsonElement root) =>
        root.GetProperty("event").GetString() == "subscribe" && root.GetProperty("subscription").GetProperty("name").GetString() == "trade"
            ? new Subscription(Strings(root.GetProperty("pair"))) : null;

    public override IReadOnlyList<Frame> Snapshot(string pair, IReadOnlyList<MarketTick> history) =>
        [Json(new { @event = "subscriptionStatus", status = "subscribed", pair, channelID = Channel(pair), channelName = "trade", subscription = new { name = "trade" } }),
         Trades(pair, history)];

    public override Frame Live(MarketTick record) => Trades(record.Ticker, [record]);

    private int Channel(string pair) => Array.IndexOf(Markets, pair) + 1;

    private Frame Trades(string pair, IReadOnlyList<MarketTick> records)
    {
        var rows = records.Select(r => new[]
        {
            Number(r.Price), Number(r.Volume), Number((r.TradedAt.UtcTicks - DateTime.UnixEpoch.Ticks) / (decimal)TimeSpan.TicksPerSecond),
            r.TradeId % 2 == 0 ? "b" : "s", r.TradeId % 3 == 0 ? "l" : "m", "",
        });
        return Json(new object[] { Channel(pair), rows, "trade", pair });
    }
}
