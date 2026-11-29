namespace Aggregator.Modules.Ticks.Contracts;

/// <summary>Immutable input carried by the writer, disk buffer and replay journal.</summary>
public sealed record TickBatch(
    IReadOnlyList<TickRecord> Records,
    IReadOnlyList<RejectedRecord> Rejected,
    IReadOnlyDictionary<string, SequenceCheckpoint> Checkpoints)
{
    public Guid CommandId { get; init; } = Guid.NewGuid();
    public DateTimeOffset? ValidatedAtUtc { get; init; }
}
