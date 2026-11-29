using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Modules.Ticks.Staged.Contracts;

/// <summary>One scope executes these commands in order. Each successful command commits its own transaction.</summary>
public interface IStagedTicksModule
{
    Task ExecuteAsync(StoreTicksCommand command, CancellationToken cancellationToken = default);
    Task ExecuteAsync(StoreRejectedCommand command, CancellationToken cancellationToken = default);
    Task<BatchOutcome> ExecuteAsync(AdvanceCheckpointCommand command, CancellationToken cancellationToken = default);
}
