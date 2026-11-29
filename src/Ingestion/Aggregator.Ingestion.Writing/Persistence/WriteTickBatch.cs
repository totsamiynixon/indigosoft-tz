using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Persistence;

/// <summary>Writes the batch. In staged mode success means trades committed and remaining work durably handed off.</summary>
public delegate Task<BatchOutcome> WriteTickBatch(TickBatch batch, CancellationToken cancellationToken);
