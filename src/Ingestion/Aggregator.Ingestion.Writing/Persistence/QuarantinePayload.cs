using System.Text.Json;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Persistence;

/// <summary>
/// The raw payload of the quarantine rows that the writer creates itself (in-batch conflicts, poison records). It leaves out the
/// receive time, so the same record redelivered later gets the same payload hash and collapses into the one quarantine row
/// (the table is keyed by provider, payload hash and reason).
/// </summary>
internal static class QuarantinePayload
{
    public static string Of(TickRecord record) => record.MarketPayload();

    /// <summary>JSON-escaped, so a payload the database refuses as text (for example with a NUL character) can still be stored.</summary>
    public static string Of(RejectedRecord rejection) => JsonSerializer.Serialize(new
    {
        rejection.ProviderId,
        rejection.RawPayload,
        rejection.ReasonCode,
        rejection.Reason,
    });
}
