using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Modules.Ticks.AtomicBatch.Contracts;

/// <summary>Commit trades, quarantine and checkpoints in one transaction across three tables.</summary>
public interface IAtomicBatchTicksModule
{
    Task<BatchOutcome> ExecuteAsync(StoreTickBatchCommand command, CancellationToken cancellationToken = default);
}
