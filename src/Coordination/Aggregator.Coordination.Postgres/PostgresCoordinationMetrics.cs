using System.Diagnostics.Metrics;
using Aggregator.Core;

namespace Aggregator.Coordination.Postgres;

internal static class PostgresCoordinationMetrics
{
    private static readonly Counter<long> LocksLost = AggregatorTelemetry.Meter.CreateCounter<long>(
        "ownership.locks.lost", description: "Held locks whose connection was lost (then re-acquired or given back); tag provider");

    public static void LockLost(string providerId) => LocksLost.Add(1, new KeyValuePair<string, object?>("provider", providerId));
}
