namespace Aggregator.Modules.Ticks.Contracts;

/// <summary>A message or record that could not be turned into a valid Tick. Goes to the quarantine table.</summary>
public sealed record RejectedRecord(
    string ProviderId,
    string RawPayload,
    string ReasonCode,
    string Reason,
    DateTimeOffset ReceivedAtUtc)
{
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public long? TradeSequence { get; init; }
}
