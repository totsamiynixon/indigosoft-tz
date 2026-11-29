using Npgsql;

namespace Aggregator.Coordination.Postgres;

/// <summary>
/// Connection settings shared by every coordination connection (provider locks and the heartbeat): they all announce this instance
/// through <c>application_name</c>, are never pooled (a lock lives exactly as long as its connection, and a released connection is
/// really closed), fail fast, and use TCP keepalive so that a silently vanished peer is noticed in about a minute instead of hours.
/// </summary>
internal static class PostgresConnectionString
{
    public static string Create(PostgresCoordinationOptions options, string instanceId) => new NpgsqlConnectionStringBuilder(options.ConnectionString)
    {
        ApplicationName = options.ApplicationNamePrefix + instanceId,
        Pooling = false,
        Timeout = 5,
        CommandTimeout = 5,
        TcpKeepAlive = true,
        TcpKeepAliveTime = 10,
        TcpKeepAliveInterval = 5,
    }.ConnectionString;
}
