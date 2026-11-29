using System.Diagnostics.Metrics;
using System.Diagnostics;
using Aggregator.Core;

namespace Aggregator.Coordination.Core;

internal static class CoordinationMetrics
{
    public static readonly Counter<long> Acquired = AggregatorTelemetry.Meter.CreateCounter<long>(
        "ownership.acquired", description: "Providers this instance started owning; tag provider");

    public static readonly Counter<long> Released = AggregatorTelemetry.Meter.CreateCounter<long>(
        "ownership.released", description: "Providers this instance stopped owning; tags provider, reason=rebalance|lost|shutdown");

    public static readonly Counter<long> StartFailures = AggregatorTelemetry.Meter.CreateCounter<long>(
        "ownership.start.failures", description: "Providers that could not be started after their lock was taken; tag provider");

    public static readonly Counter<long> HandoverFailures = AggregatorTelemetry.Meter.CreateCounter<long>(
        "ownership.handover.failures", description: "Graceful stops that failed, hit the deadline or never returned; tags provider, reason=error|timeout|hung");

    public static readonly Counter<long> ReleaseFailures = AggregatorTelemetry.Meter.CreateCounter<long>(
        "ownership.release.failures", description: "Locks that could not be released cleanly (usually their connection was gone already); tag provider");

    public static readonly Counter<long> CycleFailures = AggregatorTelemetry.Meter.CreateCounter<long>(
        "ownership.cycle.failures", description: "Coordination cycles that failed (the coordination backend was unreachable)");

    public static KeyValuePair<string, object?> Tag(string providerId) => new("provider", providerId);

    public static TagList Tags(string providerId, string reason) => new() { { "provider", providerId }, { "reason", reason } };

    public static TagList Tags(string providerId, ReleaseReason reason) => Tags(providerId, reason switch
    {
        ReleaseReason.Rebalance => "rebalance",
        ReleaseReason.Lost => "lost",
        ReleaseReason.Shutdown => "shutdown",
        _ => throw new ArgumentOutOfRangeException(nameof(reason), reason, null),
    });

    /// <summary>Registers the owned-providers gauge of one coordinator.</summary>
    public static void RegisterOwnedGauge(string instanceId, Func<int> ownedCount) =>
        AggregatorTelemetry.Meter.CreateObservableGauge(
            "ownership.owned",
            () => new Measurement<int>(ownedCount(), new KeyValuePair<string, object?>("instance", instanceId)),
            description: "Providers owned by this instance");
}
