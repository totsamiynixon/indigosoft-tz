using Aggregator.Coordination.Core;
using Medallion.Threading.Postgres;

namespace Aggregator.Coordination.Postgres;

internal sealed class PostgresProviderLock : IProviderLock
{
    private readonly PostgresDistributedLockHandle _handle;

    public PostgresProviderLock(PostgresDistributedLockHandle handle)
    {
        _handle = handle;

        // Read exactly once: the first read starts the library's connection monitor, and the property throws once the handle is disposed.
        Lost = handle.HandleLostToken;
    }

    public CancellationToken Lost { get; }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _handle.DisposeAsync();
        }
        catch (Exception) when (Lost.IsCancellationRequested)
        {
            // The connection is gone, so PostgreSQL has dropped the lock already: nothing is left to release.
        }
    }
}
