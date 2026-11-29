namespace Aggregator.Modules.Ticks.Contracts;

/// <summary>Last stream position of a provider that is durably stored together with its data.</summary>
public readonly record struct SequenceCheckpoint(long Epoch, long Seq);
