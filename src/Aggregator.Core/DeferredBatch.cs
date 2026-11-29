namespace Aggregator.Core;

public sealed record DeferredBatch<TBatch>(long Ticket, TBatch Batch);
