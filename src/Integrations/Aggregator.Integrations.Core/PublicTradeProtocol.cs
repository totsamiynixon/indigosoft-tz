using System.Net.WebSockets;
using System.Text.Json;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Core;

public abstract class PublicTradeProtocol(ProviderOptions provider) : IProviderProtocol
{
    protected ProviderOptions Provider { get; } = provider;
    public abstract ProviderCapabilities Capabilities { get; }
    public virtual IProviderProtocol OpenSession() => this;
    public virtual bool AcceptsBinaryJson => false;
    public Uri ConfigureConnection(ClientWebSocketOptions options, Uri baseUri) => baseUri;
    public abstract IReadOnlyList<string> CreateSubscribeMessages();

    public ProviderMessage Parse(string text, DateTimeOffset receivedAtUtc)
    {
        try
        {
            using var document = JsonDocument.Parse(text);
            return Decode(document.RootElement, receivedAtUtc);
        }
        catch (Exception ex) when (IsInvalidFrame(ex))
        {
            return new MalformedMessage(ex.Message, RejectReasonCodes.SchemaViolation, text);
        }
    }

    protected abstract ProviderMessage Decode(JsonElement root, DateTimeOffset receivedAt);
    protected static bool IsInvalidFrame(Exception error) =>
        error is JsonException or FormatException or OverflowException or InvalidOperationException or KeyNotFoundException or IndexOutOfRangeException;

    protected string ReadPair(JsonElement value)
    {
        var pair = value.GetString();
        return pair is not null && Provider.Instruments.Contains(pair, StringComparer.Ordinal)
            ? pair : throw new JsonException("Unexpected or missing trading pair.");
    }

    protected static decimal DecimalString(JsonElement value) =>
        TickNormalizer.TryReadDecimal(value.GetString(), out var number) ? number : throw new JsonException("Expected decimal string.");

    protected RecordsMessage Trade(string pair, long id, decimal price, decimal volume, long time, DateTimeOffset received, JsonElement raw)
    {
        if (id < 0)
        {
            throw new JsonException("Negative trade number.");
        }

        var key = TickNormalizer.TradeKey(pair, id);
        var tick = TickNormalizer.Normalize(Provider.Id, key, pair, price, volume, TimestampConverter.FromUnixMilliseconds(time), received);
        return new RecordsMessage([tick.ToParsedItem(Provider.Id, raw.GetRawText(), received)]);
    }
}
