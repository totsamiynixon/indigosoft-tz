using System.Diagnostics.Metrics;
using Aggregator.Core;

namespace Aggregator.Ingestion.Reading;

/// <summary>Instruments of the reading side that <see cref="AggregatorTelemetry"/> does not define; they live on the same meter.</summary>
internal static class ReaderMetrics
{
    public static readonly Counter<long> BackfillFailures = AggregatorTelemetry.Meter.CreateCounter<long>(
        "provider.backfill.failures", description: "Failed REST backfill requests; every one is retried with backoff");

    public static readonly Counter<long> RotationFailures = AggregatorTelemetry.Meter.CreateCounter<long>(
        "provider.rotation.failures", description: "Planned connection swaps that did not happen (replacement failed or stayed silent); the old connection is kept");

    public static readonly Counter<long> ItemFailures = AggregatorTelemetry.Meter.CreateCounter<long>(
        "provider.items.failed", description: "Received items dropped because processing them threw");

    public static readonly Counter<long> Abandoned = AggregatorTelemetry.Meter.CreateCounter<long>(
        "provider.items.abandoned", description: "Received items not enqueued because the reader was stopped first");
}
