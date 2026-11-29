namespace Aggregator.Integrations.Core.History;

/// <summary>Optional extension of a WebSocket integration. Each invocation owns one reader's recovery state.</summary>
public interface IHistoryIntegration : IProviderIntegration
{
    /// <summary>Run the subscription and await any recovery workers. Stop cancels network I/O; abort
    /// sets the deadline for delivering live items already received.</summary>
    Task RunHistoryAsync(ProviderOptions provider, HistoryContext context, HistorySubscription subscribe,
        CancellationToken stop, CancellationToken abort);
}
