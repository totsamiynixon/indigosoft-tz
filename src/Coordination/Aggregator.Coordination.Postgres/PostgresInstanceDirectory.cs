using System.Data;
using Npgsql;

namespace Aggregator.Coordination.Postgres;

/// <summary>
/// Instance discovery through <c>pg_stat_activity</c>: every instance connects with <c>application_name</c> = prefix + instanceId, so the
/// number of distinct such names in this database is the number of live instances (advisory locks are per database, so are the instances).
/// This directory keeps one dedicated heartbeat connection with that name; it exists exactly as long as the instance is alive, and the
/// server drops it when the process dies. Called only from the coordinator loop (serial).
/// </summary>
internal sealed class PostgresInstanceDirectory(string connectionString, string applicationNamePrefix) : IInstanceDirectory
{
    private const string CountSql = """
        SELECT count(DISTINCT application_name)
        FROM pg_stat_activity
        WHERE datname = current_database()
          AND backend_type = 'client backend'
          AND starts_with(application_name, @prefix)
        """;

    private NpgsqlConnection? _connection;

    public async Task<int> CountLiveInstancesAsync(CancellationToken cancellationToken)
    {
        try
        {
            var connection = await EnsureOpenAsync(cancellationToken);
            await using var command = new NpgsqlCommand(CountSql, connection);
            command.Parameters.AddWithValue("prefix", applicationNamePrefix);

            // This instance is alive by definition, whatever the view shows (a role that may not see session details counts none).
            return Math.Max(1, (int)(long)(await command.ExecuteScalarAsync(cancellationToken))!);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            // The heartbeat connection may be the broken one: start over with a fresh one next time.
            await DiscardConnectionAsync();
            throw;
        }
    }

    public ValueTask DisposeAsync() => DiscardConnectionAsync();

    private async Task<NpgsqlConnection> EnsureOpenAsync(CancellationToken cancellationToken)
    {
        if (_connection is { State: ConnectionState.Open })
        {
            return _connection;
        }

        await DiscardConnectionAsync();
        var connection = new NpgsqlConnection(connectionString);
        try
        {
            await connection.OpenAsync(cancellationToken);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }

        _connection = connection;
        return connection;
    }

    private async ValueTask DiscardConnectionAsync()
    {
        var connection = _connection;
        _connection = null;
        if (connection is not null)
        {
            await connection.DisposeAsync();
        }
    }
}
