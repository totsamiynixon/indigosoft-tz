using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Persistence;

/// <summary>Entry point used by the ingestion writer for the selected module.</summary>
public delegate Task<BatchOutcome> WriteTickBatch(TickBatch batch, CancellationToken cancellationToken);
