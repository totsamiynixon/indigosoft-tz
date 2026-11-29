using System.Text.Json;
using Simulator.Model;

namespace Simulator.Protocols;

internal sealed class AlphaProtocol : ProtocolBase
{
    public override string WebSocketPath => "/ws";
    public override string[] Markets { get; } = ["BTCUSDT", "ETHUSDT", "SOLUSDT"];

    protected override Subscription? Subscribe(JsonElement root)
    {
        if (root.GetProperty("method").GetString() != "SUBSCRIBE")
        {
            return null;
        }

        var streams = Strings(root.GetProperty("params"));
        return streams.All(s => s.EndsWith("@trade", StringComparison.Ordinal) && s == s.ToLowerInvariant())
            ? new Subscription(streams.Select(s => s[..^6].ToUpperInvariant()).ToArray(), root.GetProperty("id").Clone()) : null;
    }

    public override Frame? Acknowledge(Subscription request) => Json(new { result = (object?)null, id = request.RequestId });

    public override Frame Live(MarketTick record)
    {
        var millis = record.TradedAt.ToUnixTimeMilliseconds();
        return Json(new Dictionary<string, object>
        {
            ["e"] = "trade", ["E"] = millis, ["s"] = record.Ticker, ["t"] = record.TradeId,
            ["p"] = Number(record.Price), ["q"] = Number(record.Volume), ["T"] = millis,
            ["m"] = record.TradeId % 2 == 0, ["M"] = true,
        });
    }
}
