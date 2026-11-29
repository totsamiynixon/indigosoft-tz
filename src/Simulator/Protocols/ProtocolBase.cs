using System.Globalization;
using System.Text.Json;
using Simulator.Model;

namespace Simulator.Protocols;

internal abstract class ProtocolBase : IProviderProtocol
{
    public abstract string WebSocketPath { get; }
    public abstract string[] Markets { get; }
    public virtual Frame? Heartbeat => null;
    public virtual Frame SchemaViolation => Json(new { error = "injected invalid trade" });
    public virtual Frame? Acknowledge(Subscription request) => null;
    public virtual IReadOnlyList<Frame> Snapshot(string pair, IReadOnlyList<MarketTick> history) => [];
    public abstract Frame Live(MarketTick record);
    protected abstract Subscription? Subscribe(JsonElement root);

    public Subscription? Parse(ReadOnlySpan<byte> message)
    {
        try
        {
            var reader = new Utf8JsonReader(message);
            using var document = JsonDocument.ParseValue(ref reader);
            var request = Subscribe(document.RootElement);
            return request is not null && request.Pairs.Length > 0 && request.Pairs.All(Markets.Contains) ? request : null;
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException or KeyNotFoundException)
        {
            return null;
        }
    }

    protected static string[] Strings(JsonElement list) =>
        list.EnumerateArray().Select(item => item.GetString() ?? throw new JsonException()).Distinct(StringComparer.Ordinal).ToArray();

    protected static Frame Json<T>(T value, bool binary = false) => new(JsonSerializer.SerializeToUtf8Bytes(value), binary);
    protected static string Number(decimal value) => value.ToString(CultureInfo.InvariantCulture);
}
