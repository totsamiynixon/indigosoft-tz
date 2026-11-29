namespace Aggregator.Modules.Ticks.Contracts;

/// <summary>
/// Canonical quote. TradeId is the native ID, an encoded exchange position, or an ID assigned to an observation.
/// </summary>
public sealed record TickRecord(
    string ProviderId,
    string TradeId,
    string Ticker,
    decimal Price,
    decimal Volume,
    DateTimeOffset TimestampUtc,
    DateTimeOffset ReceivedAtUtc)
{
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public long? TradeSequence { get; init; }

    public TradeFields? Observation { get; init; }

    public string MarketPayload() => System.Text.Json.JsonSerializer.Serialize(new
    {
        ProviderId, TradeId, Ticker, Price, Volume, TimestampUtc
    });

    public TickKey Key => new(ProviderId, TradeId);
}
