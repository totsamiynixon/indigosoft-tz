using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Modules.Ticks.BatchWithStatus.Contracts;

/// <summary>Append valid and rejected ingest results and advance their checkpoints atomically.</summary>
public interface IBatchWithStatusTicksModule
{
    Task<BatchOutcome> ExecuteAsync(StoreIngestResultsCommand command, CancellationToken cancellationToken = default);
}
