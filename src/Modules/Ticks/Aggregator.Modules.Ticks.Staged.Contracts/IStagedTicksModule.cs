using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Modules.Ticks.Staged.Contracts;

/// <summary>One transaction per command. Quarantine and checkpoint can run in a later process.</summary>
public interface IStagedTicksModule
{
    Task<BatchOutcome> ExecuteAsync(StoreTicksCommand command, CancellationToken cancellationToken = default);
    Task ExecuteAsync(StoreRejectedCommand command, CancellationToken cancellationToken = default);
    Task<BatchOutcome> ExecuteAsync(AdvanceCheckpointCommand command, CancellationToken cancellationToken = default);
}
