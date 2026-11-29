using Aggregator.Coordination.Core;

namespace Aggregator.Coordination.Postgres;

/// <summary>Takes the per-provider locks. Disposed by the coordinator when it stops.</summary>
internal interface IProviderLockFactory : IAsyncDisposable
{
    /// <summary>Tries to take the lock without waiting; null when somebody else holds it. Throws when the database is unreachable.</summary>
    Task<IProviderLock?> TryAcquireAsync(string providerId, CancellationToken cancellationToken);
}
