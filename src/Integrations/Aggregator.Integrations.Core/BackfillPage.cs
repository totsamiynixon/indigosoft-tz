using Aggregator.Integrations.Core.Messages;

namespace Aggregator.Integrations.Core;

/// <param name="Epoch">Provider epoch of the returned items.</param>
/// <param name="OldestAvailableSeq">Oldest sequence the provider still retains; if greater than the requested fromSeq the difference is lost.</param>
public sealed record BackfillPage(
    IReadOnlyList<ParsedItem> Items,
    long? Epoch,
    long? OldestAvailableSeq,
    bool HasMore);
