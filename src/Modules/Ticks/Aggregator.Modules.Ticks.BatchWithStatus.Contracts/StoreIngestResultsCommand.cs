using Aggregator.Core.Cqrs;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Modules.Ticks.BatchWithStatus.Contracts;

public sealed record StoreIngestResultsCommand(
    IReadOnlyList<IngestResult> Results,
    IReadOnlyDictionary<string, SequenceCheckpoint> Checkpoints,
    DateTimeOffset? ValidatedAtUtc = null) : ICommand<BatchOutcome>;
