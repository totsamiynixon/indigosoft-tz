using System.Diagnostics.Metrics;
using System.Diagnostics;

namespace Aggregator.Core;

/// <summary>
/// Single shared ActivitySource and Meter. Every counter carries a "provider" tag where it makes sense.
/// Exporters subscribe with <c>AddSource("Aggregator")</c> / <c>AddMeter("Aggregator")</c>.
/// Queue depth / connection state gauges are registered by the components that own that state.
/// </summary>
public static class AggregatorTelemetry
{
    public const string Name = "Aggregator";

    public static readonly ActivitySource ActivitySource = new(Name);
    public static readonly Meter Meter = new(Name);

    // Receive side
    public static readonly Counter<long> Received = Meter.CreateCounter<long>("tick.received", description: "Records parsed from provider messages");
    public static readonly Counter<long> Malformed = Meter.CreateCounter<long>("tick.malformed", description: "Messages that could not be parsed (quarantined)");
    public static readonly Counter<long> Duplicates = Meter.CreateCounter<long>("tick.duplicates", description: "Duplicates dropped; tag layer=batch|database");
    public static readonly Counter<long> Conflicts = Meter.CreateCounter<long>("tick.conflicts", description: "Same key, different content (first record kept)");
    public static readonly Counter<long> Enqueued = Meter.CreateCounter<long>("tick.enqueued");

    // Write side
    public static readonly Counter<long> Written = Meter.CreateCounter<long>("tick.written", description: "Rows newly inserted");
    public static readonly Counter<long> Quarantined = Meter.CreateCounter<long>("tick.quarantined", description: "Records stored in quarantine; tag reason");
    public static readonly Counter<long> WriteFailures = Meter.CreateCounter<long>("tick.write.failures", description: "Failed write attempts; tag kind=transient|data|system");
    public static readonly Counter<long> WriteRetries = Meter.CreateCounter<long>("tick.write.retries");
    public static readonly Counter<long> DiskBuffered = Meter.CreateCounter<long>("tick.diskbuffer.written", description: "Records spilled to the disk buffer");
    public static readonly Counter<long> DiskDrained = Meter.CreateCounter<long>("tick.diskbuffer.drained", description: "Records replayed from the disk buffer into the DB");
    public static readonly Histogram<int> BatchSize = Meter.CreateHistogram<int>("tick.batch.size");
    public static readonly Histogram<double> WriteDurationMs = Meter.CreateHistogram<double>("tick.write.duration", unit: "ms");
    public static readonly Histogram<double> ReceiveToCommitMs = Meter.CreateHistogram<double>(
        "tick.receive_to_commit", unit: "ms", description: "Time from receipt to the acknowledged commit of a newly inserted trade");

    // Connections
    public static readonly Counter<long> Reconnects = Meter.CreateCounter<long>("provider.reconnects");
    public static readonly Counter<long> Stalls = Meter.CreateCounter<long>("provider.stalls", description: "Idle timeouts");
    public static readonly Counter<long> Rotations = Meter.CreateCounter<long>("provider.rotations", description: "Planned make-before-break connection swaps");
    public static readonly Counter<long> SeqGaps = Meter.CreateCounter<long>("provider.seq.gaps", description: "Detected gaps in provider sequence");
    public static readonly Counter<long> SeqLost = Meter.CreateCounter<long>("provider.seq.lost", description: "Records lost because the gap is older than provider retention");
    public static readonly Counter<long> Backfilled = Meter.CreateCounter<long>("provider.backfilled", description: "Records fetched through REST backfill");
    public static readonly Counter<long> NeedsAttention = Meter.CreateCounter<long>("provider.needs_attention", description: "Auth failures and other cases a human must fix");
}
