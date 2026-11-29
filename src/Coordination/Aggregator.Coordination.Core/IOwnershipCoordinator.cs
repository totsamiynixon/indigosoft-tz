namespace Aggregator.Coordination.Core;

/// <summary>Decides which providers this instance reads, and keeps deciding until cancelled.</summary>
public interface IOwnershipCoordinator
{
    /// <summary>
    /// Runs until <paramref name="cancellationToken"/> is cancelled; on cancellation hands over every owned provider gracefully and returns.
    /// Once per instance.
    /// </summary>
    Task RunAsync(IReadOnlyCollection<string> providerIds, IOwnershipHandler handler, CancellationToken cancellationToken);

    /// <summary>Providers currently owned by this instance (for /health and metrics).</summary>
    IReadOnlyCollection<string> Owned { get; }
}
