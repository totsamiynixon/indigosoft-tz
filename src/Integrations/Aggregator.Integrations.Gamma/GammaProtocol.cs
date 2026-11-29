using System.Text.Json;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Gamma;

internal sealed class GammaProtocol(ProviderOptions options) : PublicTradeProtocol(options)
{
    private readonly HashSet<string> _awaitingSnapshot = new(options.Instruments, StringComparer.Ordinal);
    public override ProviderCapabilities Capabilities { get; } = new(false, false, true, AllowsOverlappingConnections: false, HasAnonymousTrades: true);
    public override IProviderProtocol OpenSession() => new GammaProtocol(Provider);

    public override IReadOnlyList<string> CreateSubscribeMessages() =>
        [JsonSerializer.Serialize(new { @event = "subscribe", pair = Provider.Instruments, subscription = new { name = "trade" } })];

    protected override ProviderMessage Decode(JsonElement root, DateTimeOffset receivedAt)
    {
        if (root.ValueKind == JsonValueKind.Object)
        {
            return root.GetProperty("event").GetString() switch
            {
                "subscriptionStatus" when root.GetProperty("status").GetString() == "subscribed" => new SubscribedMessage(null),
                "subscriptionStatus" => new ServerNoticeMessage("subscription", root.GetRawText(), true),
                "heartbeat" or "systemStatus" or "pong" => new HeartbeatMessage(),
                _ => throw new JsonException("Unknown Kraken service event."),
            };
        }

        if (root.GetArrayLength() != 4)
        {
            throw new JsonException("Expected four Kraken channel frame elements.");
        }

        var channelFirst = root[2].GetString() == "trade";
        var pair = ReadPair(root[channelFirst ? 3 : 2]);
        if (!channelFirst && root[3].GetString() != "trade")
        {
            throw new JsonException("Expected Kraken trade channel.");
        }

        var rows = root[1].EnumerateArray();
        var snapshot = _awaitingSnapshot.Remove(pair);
        var parsed = new List<ParsedItem>();
        var trades = new List<TradeFields>();
        foreach (var row in rows)
        {
            try
            {
                var price = DecimalString(row[0]);
                var volume = DecimalString(row[1]);
                var seconds = DecimalString(row[2]);
                var side = row[3].GetString() switch { "b" or "buy" => "b", "s" or "sell" => "s", _ => throw new JsonException("Invalid side.") };
                var order = row[4].GetString() switch { "m" or "market" => "m", "l" or "limit" => "l", _ => throw new JsonException("Invalid order type.") };
                var misc = row[5].GetString();
                var timestamp = TimestampConverter.FromUnixSeconds(seconds);
                if (price <= 0 || volume <= 0 || !timestamp.IsSuccess || timestamp.Value > receivedAt.AddMinutes(5) || misc is null || misc.Contains('\0'))
                {
                    throw new JsonException("Invalid Kraken trade fields.");
                }

                trades.Add(new TradeFields(pair, price, volume, seconds, side, order, misc));
            }
            catch (Exception ex) when (IsInvalidFrame(ex))
            {
                var failure = new ParseFailure(RejectReasonCodes.SchemaViolation, ex.Message);
                parsed.Add(new ParsedItem(null, null, null, failure.ToRejection(Provider.Id, row.GetRawText(), receivedAt)));
            }
        }

        parsed.Add(new ParsedItem(null, null, null, null, new AnonymousTrades(pair, snapshot, trades, receivedAt)));
        return new RecordsMessage(parsed);
    }
}
