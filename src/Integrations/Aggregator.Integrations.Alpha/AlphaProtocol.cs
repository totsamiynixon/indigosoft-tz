using System.Text.Json;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Integrations.Core;

namespace Aggregator.Integrations.Alpha;

internal sealed class AlphaProtocol(ProviderOptions options) : PublicTradeProtocol(options)
{
    public override ProviderCapabilities Capabilities { get; } = new(false, false, false);

    public override IReadOnlyList<string> CreateSubscribeMessages() =>
        [JsonSerializer.Serialize(new { method = "SUBSCRIBE", @params = Provider.Instruments.Select(p => p.ToLowerInvariant() + "@trade"), id = 1 })];

    protected override ProviderMessage Decode(JsonElement root, DateTimeOffset receivedAt)
    {
        if (root.TryGetProperty("result", out var result) && result.ValueKind == JsonValueKind.Null)
        {
            return new SubscribedMessage(null);
        }

        var trade = root.TryGetProperty("data", out var data) ? data : root;
        if (trade.GetProperty("e").GetString() != "trade")
        {
            throw new JsonException("Expected individual trade event.");
        }

        _ = trade.GetProperty("E").GetInt64();
        return Trade(ReadPair(trade.GetProperty("s")), trade.GetProperty("t").GetInt64(),
            DecimalString(trade.GetProperty("p")), DecimalString(trade.GetProperty("q")),
            trade.GetProperty("T").GetInt64(), receivedAt, trade);
    }
}
