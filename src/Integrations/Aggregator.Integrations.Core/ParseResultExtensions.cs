using Aggregator.Integrations.Core.Messages;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Core;

public static class ParseResultExtensions
{
    /// <summary>
    /// The item a protocol hands to the reader: the record, or a quarantine entry that keeps the raw payload and says what was wrong.
    /// <paramref name="epoch"/> and <paramref name="seq"/> stay null for providers without a sequence.
    /// </summary>
    public static ParsedItem ToParsedItem(
        this ParseResult<TickRecord> result,
        string providerId,
        string rawPayload,
        DateTimeOffset receivedAtUtc,
        long? epoch = null,
        long? seq = null) =>
        result.TryGetValue(out var record, out var failure)
            ? new ParsedItem(epoch, seq, record, null)
            : new ParsedItem(epoch, seq, null, failure.ToRejection(providerId, rawPayload, receivedAtUtc));
}
