namespace Aggregator.Ingestion.Reading;

/// <summary>
/// A start condition the host can register (any number of them): provider reading begins only after every gate has opened, e.g.
/// the database is reachable and its schema is verified. A gate keeps retrying on its own while the condition is not met and
/// throws only for a problem that must stop the host (e.g. the schema was never applied).
/// </summary>
public interface IReadinessGate
{
    /// <summary>Completes when ingestion may start; honours <paramref name="cancellationToken"/> (host shutdown).</summary>
    Task WaitUntilReadyAsync(CancellationToken cancellationToken);
}
