namespace Aggregator.Coordination.Postgres;

/// <summary>Sees which instances are alive. Disposed by the coordinator when it stops, so the instance disappears at once.</summary>
internal interface IInstanceDirectory : IAsyncDisposable
{
    /// <summary>Number of live instances including this one (at least 1). Throws when the database is unreachable.</summary>
    Task<int> CountLiveInstancesAsync(CancellationToken cancellationToken);
}
