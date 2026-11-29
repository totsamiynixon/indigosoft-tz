using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Persistence;

public delegate Task<BatchOutcome> FinishTickBatch(Guid batchId, CancellationToken cancellationToken);
