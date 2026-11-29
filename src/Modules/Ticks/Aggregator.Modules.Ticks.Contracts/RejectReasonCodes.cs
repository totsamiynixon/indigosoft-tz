namespace Aggregator.Modules.Ticks.Contracts;

/// <summary>Stable reason codes stored in quarantine and used as metric tags.</summary>
public static class RejectReasonCodes
{
    public const string Malformed = "malformed";
    public const string SchemaViolation = "schema_violation";
    public const string RuleViolation = Aggregator.Core.TradeValues.Invalid;
    public const string Oversized = "oversized";
    public const string Conflict = "conflict";
    public const string Poison = "poison_record";
    public const string FutureTimestamp = Aggregator.Core.TradeValues.FutureTimestamp;
}
