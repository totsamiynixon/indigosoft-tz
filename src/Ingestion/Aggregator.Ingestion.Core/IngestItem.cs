using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Core;

/// <summary>
/// One unit between the provider readers and the batch writer. Exactly one of Record / Rejection is set.
/// Epoch/Seq (when the provider has them) advance the stored checkpoint together with the batch that contains the item.
/// </summary>
public sealed record IngestItem(
    string ProviderId,
    TickRecord? Record,
    RejectedRecord? Rejection,
    long? Epoch,
    long? Seq);
