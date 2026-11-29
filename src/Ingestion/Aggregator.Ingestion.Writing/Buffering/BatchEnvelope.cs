using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Buffering;

internal sealed record BatchEnvelope(
    List<TickRecord> Records,
    List<RejectedRecord> Rejected,
    Dictionary<string, SequenceCheckpoint> Checkpoints,
    Guid? CommandId,
    DateTimeOffset? ValidatedAtUtc);
