using System.Text.Json;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Deribit;

internal sealed class DeribitProtocol(ProviderOptions options) : PublicTradeProtocol(options)
{
    internal const string Instrument = "BTC-PERPETUAL";
    private const string Channel = "trades.BTC-PERPETUAL.100ms";
    public override ProviderCapabilities Capabilities { get; } = new(true, false, false);

    public override IReadOnlyList<string> CreateSubscribeMessages() =>
        [JsonSerializer.Serialize(new { jsonrpc = "2.0", id = 1, method = "public/subscribe", @params = new { channels = new[] { Channel } } })];

    protected override ProviderMessage Decode(JsonElement root, DateTimeOffset receivedAt)
    {
        if (root.GetProperty("jsonrpc").GetString() != "2.0") throw new JsonException("Expected JSON-RPC 2.0.");
        if (root.TryGetProperty("error", out var error))
            return new ServerNoticeMessage(error.GetProperty("code").GetRawText(), error.GetProperty("message").GetString() ?? "Subscription failed", true);
        if (root.TryGetProperty("result", out var channels) && root.GetProperty("id").GetInt32() == 1 &&
            channels.EnumerateArray().Any(c => c.GetString() == Channel)) return new SubscribedMessage(0);
        var parameters = root.GetProperty("params");
        if (root.GetProperty("method").GetString() != "subscription" || parameters.GetProperty("channel").GetString() != Channel)
            throw new JsonException("Unexpected Deribit subscription.");
        return new RecordsMessage(parameters.GetProperty("data").EnumerateArray().Select(r => ParseTrade(r, receivedAt)).ToArray());
    }

    public ParsedItem ParseTrade(JsonElement row, DateTimeOffset receivedAt)
    {
        long? sequence = null;
        ParseFailure failure;
        try
        {
            var pair = ReadPair(row.GetProperty("instrument_name"));
            var number = row.GetProperty("trade_seq").GetInt64();
            if (number is <= 0 or long.MaxValue) throw new JsonException("Invalid trade_seq.");
            sequence = number;
            var id = row.GetProperty("trade_id").GetString() ?? throw new JsonException("Missing trade_id.");
            var tick = TickNormalizer.Normalize(Provider.Id, id, pair, row.GetProperty("price").GetDecimal(),
                row.GetProperty("amount").GetDecimal(), TimestampConverter.FromUnixMilliseconds(row.GetProperty("timestamp").GetInt64()), receivedAt);
            if (tick.TryGetValue(out var record, out failure))
                return new ParsedItem(0, sequence, record with { TradeSequence = sequence }, null);
        }
        catch (Exception ex) when (IsInvalidFrame(ex))
        {
            failure = new ParseFailure(RejectReasonCodes.SchemaViolation, ex.Message);
        }

        var rejected = failure.ToRejection(Provider.Id, row.GetRawText(), receivedAt);
        return new ParsedItem(0, sequence, null, rejected with { TradeSequence = sequence });
    }
}
