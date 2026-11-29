using System.Diagnostics.Metrics;
using System.Diagnostics;
using Aggregator.Core;

namespace Aggregator.Ingestion.Writing;

/// <summary>Write-side telemetry that <see cref="AggregatorTelemetry"/> does not define: extra instruments on the same shared meter, and the batch span.</summary>
internal static class WritingTelemetry
{
    public static readonly Counter<long> Poisoned = AggregatorTelemetry.Meter.CreateCounter<long>(
        "tick.write.poison", description: "Records isolated by bisection and quarantined as poison_record");

    public static readonly Counter<long> Lost = AggregatorTelemetry.Meter.CreateCounter<long>(
        "tick.lost", description: "Records that could not be persisted anywhere; always accompanied by a critical log");

    public static readonly Counter<long> DiskBufferFull = AggregatorTelemetry.Meter.CreateCounter<long>(
        "tick.diskbuffer.full", description: "Batches that had to wait for disk buffer space (backpressure)");

    public static readonly Counter<long> DiskBufferErrors = AggregatorTelemetry.Meter.CreateCounter<long>(
        "tick.diskbuffer.errors", description: "I/O failures while appending to or reading from the disk buffer");

    public static readonly Counter<long> DiskBufferCorrupted = AggregatorTelemetry.Meter.CreateCounter<long>(
        "tick.diskbuffer.corrupted", description: "Damaged disk buffer data; tag kind=torn_tail|entry");

    /// <summary>A span per batch, never per record, tagged with the OpenTelemetry messaging batch size.</summary>
    public static Activity? StartBatchSpan(string name, int messageCount)
    {
        var activity = AggregatorTelemetry.ActivitySource.StartActivity(name);
        activity?.SetTag("messaging.batch.message_count", messageCount);
        return activity;
    }
}
