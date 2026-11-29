namespace Aggregator.Coordination.Postgres;

/// <summary>Settings of the PostgreSQL advisory-lock coordinator; the settings every coordinator shares are <c>CoordinationOptions</c>.</summary>
public sealed class PostgresCoordinationOptions
{
    /// <summary>
    /// Direct PostgreSQL connection. Advisory locks live exactly as long as their session,
    /// so a transaction-pooling proxy such as PgBouncer would break them.
    /// </summary>
    public string ConnectionString { get; set; } = "";

    /// <summary>How often ownership is re-evaluated: instances are counted, surplus providers handed over, free ones taken.</summary>
    public TimeSpan CycleInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>More live instances than before change the fair share only after they were seen for this long (a flapping instance moves nothing).</summary>
    public TimeSpan StabilizationWindow { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// How often the connection behind each held lock is probed with a no-op query: a connection that died silently is noticed (and
    /// the lock reported lost) within about this long, and idle-connection killers leave it alone.
    /// </summary>
    public TimeSpan LockKeepaliveInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>application_name prefix, followed by the instance id: live instances are discovered through pg_stat_activity by it.</summary>
    public string ApplicationNamePrefix { get; set; } = "tick-aggregator:";
}
