using Aggregator.Coordination.Core;
using Medallion.Threading.Postgres;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Aggregator.Coordination.Postgres;

/// <summary>
/// One session-level advisory lock per provider on the DistributedLock.Postgres library. The lock is bound to its connection: when the
/// connection ends (process crash, server restart, network loss) PostgreSQL drops the lock, and the library reports it through
/// <c>HandleLostToken</c> as soon as the client sees the connection break.
/// <list type="bullet">
/// <item>
/// Multiplexing (the library default: many locks over one shared connection) is switched off on purpose. With a shared connection one
/// network blip would drop every provider at once and a lost lock could not be told from the others. With one dedicated, unpooled
/// connection per lock a loss touches exactly one provider and releasing a lock really closes its backend (visible per provider in
/// pg_locks). Providers are few, so the extra connections are cheap.
/// </item>
/// <item>
/// Reading <c>HandleLostToken</c> makes the library park a <c>pg_sleep</c> query on the connection to watch it (so a monitored lock shows up
/// in pg_stat_activity as a sleeping session). A backend that sleeps does not notice a vanished client, so after a crash the lock would
/// stay held for up to a minute. Each connection therefore asks the server to check for its client every second
/// (<c>client_connection_check_interval</c>, PostgreSQL 14+ on Linux); where the server cannot do that, a warning is logged once and the
/// slower release is accepted.
/// </item>
/// <item>
/// The connection of a held lock is probed with a no-op query every keepalive interval, so a connection that died silently is
/// noticed within about that long and idle-connection killers (proxies, NAT) leave it alone.
/// </item>
/// </list>
/// </summary>
internal sealed class PostgresProviderLockFactory : IProviderLockFactory
{
    private const string EnableDisconnectCheckSql = "SET client_connection_check_interval = '1s'";

    private readonly NpgsqlDataSource _dataSource;
    private readonly Action<PostgresConnectionOptionsBuilder> _connectionOptions;
    private readonly ILogger _logger;
    private int _disconnectCheckUnsupported;

    public PostgresProviderLockFactory(string connectionString, TimeSpan keepaliveInterval, ILogger logger)
    {
        _logger = logger;
        _connectionOptions = options => options.UseMultiplexing(false).KeepaliveCadence(keepaliveInterval);
        var builder = new NpgsqlDataSourceBuilder(connectionString);
        builder.UsePhysicalConnectionInitializer(
            static _ => throw new NotSupportedException("Lock connections are opened asynchronously only."),
            EnableDisconnectCheckAsync);
        _dataSource = builder.Build();
    }

    public async Task<IProviderLock?> TryAcquireAsync(string providerId, CancellationToken cancellationToken)
    {
        var key = new PostgresAdvisoryLockKey("tick-aggregator:provider:" + providerId, allowHashing: true);
        var distributedLock = new PostgresDistributedLock(key, _dataSource, _connectionOptions);

        var handle = await distributedLock.TryAcquireAsync(TimeSpan.Zero, cancellationToken);
        if (handle is null)
        {
            return null;
        }

        try
        {
            return new PostgresProviderLock(handle);
        }
        catch
        {
            // Nobody else knows this handle: it must not stay behind holding the lock.
            await handle.DisposeAsync();
            throw;
        }
    }

    public ValueTask DisposeAsync() => _dataSource.DisposeAsync();

    private async Task EnableDisconnectCheckAsync(NpgsqlConnection connection)
    {
        if (Volatile.Read(ref _disconnectCheckUnsupported) == 1)
        {
            return;
        }

        try
        {
            await using var command = new NpgsqlCommand(EnableDisconnectCheckSql, connection);
            await command.ExecuteNonQueryAsync();
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedObject or PostgresErrorCodes.InvalidParameterValue)
        {
            // Unknown parameter (PostgreSQL older than 14) or a platform that cannot watch the client socket.
            if (Interlocked.Exchange(ref _disconnectCheckUnsupported, 1) == 0)
            {
                _logger.DisconnectCheckUnsupported(ex.MessageText);
            }
        }
    }
}
