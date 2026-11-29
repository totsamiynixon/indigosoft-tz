using Aggregator.Core.Cqrs;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Aggregator.Modules.Ticks.Postgres.Storage;

/// <summary>
/// The scope's connection and transaction. <see cref="BeginAsync"/> opens both; every statement of the scope's handlers runs on
/// <see cref="Connection"/> inside <see cref="Transaction"/>, so nothing is visible to others before <see cref="CommitAsync"/>.
/// The connection goes back to the pool as soon as the transaction has ended.
/// </summary>
public sealed partial class NpgsqlUnitOfWork(NpgsqlDataSource dataSource, ILogger<NpgsqlUnitOfWork> logger)
    : IUnitOfWork, IAsyncDisposable
{
    private NpgsqlConnection? _connection;
    private NpgsqlTransaction? _transaction;

    public NpgsqlConnection Connection => _connection ?? throw NotStarted();

    public NpgsqlTransaction Transaction => _transaction ?? throw NotStarted();

    public async Task BeginAsync(CancellationToken cancellationToken)
    {
        if (_connection is not null)
        {
            throw new InvalidOperationException("The unit of work has already been started.");
        }

        _connection = await dataSource.OpenConnectionAsync(cancellationToken);
        _transaction = await _connection.BeginTransactionAsync(cancellationToken);
    }

    public async Task CommitAsync(CancellationToken cancellationToken)
    {
        await Transaction.CommitAsync(cancellationToken);
        await EndAsync();
    }

    /// <summary>
    /// Does not throw when the connection is already gone: the pipeline calls this while another exception is in flight, and that
    /// one (which the retry logic classifies) must reach the caller. A dead connection takes its transaction with it, because
    /// PostgreSQL aborts the transaction of a closed session, so nothing is left undone.
    /// </summary>
    public async Task RollbackAsync(CancellationToken cancellationToken)
    {
        if (_transaction is { } transaction)
        {
            try
            {
                await transaction.RollbackAsync(cancellationToken);
            }
            catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException)
            {
                LogRollbackFailed(ex);
            }
        }

        await EndAsync();
    }

    public ValueTask DisposeAsync() => EndAsync();

    private async ValueTask EndAsync()
    {
        var transaction = _transaction;
        var connection = _connection;
        _transaction = null;
        _connection = null;

        if (transaction is not null)
        {
            await transaction.DisposeAsync();
        }

        if (connection is not null)
        {
            await connection.DisposeAsync();
        }
    }

    private static InvalidOperationException NotStarted() => new("The unit of work has not been started.");

    // Debug on purpose: the failure that made the caller roll back is already logged (and counted) with the same root cause.
    [LoggerMessage(Level = LogLevel.Debug, Message = "Rolling back the Tick transaction failed; the connection is discarded and PostgreSQL aborts the transaction")]
    private partial void LogRollbackFailed(Exception exception);
}
