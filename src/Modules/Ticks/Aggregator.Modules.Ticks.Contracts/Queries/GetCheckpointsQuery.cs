namespace Aggregator.Modules.Ticks.Contracts.Queries;

/// <summary>Last durable checkpoint per provider (resume point after restart / failover).</summary>
public sealed record GetCheckpointsQuery : TickQuery<IReadOnlyDictionary<string, SequenceCheckpoint>>;
