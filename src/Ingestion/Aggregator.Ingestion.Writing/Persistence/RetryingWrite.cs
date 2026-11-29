using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Persistence;

/// <summary>Writes a command through the retry pipeline: returns once it is committed, throws only for a data error or cancellation.</summary>
internal delegate Task<BatchOutcome> RetryingWrite(TickBatch command, CancellationToken cancellationToken);
