namespace Aggregator.Modules.Ticks.Contracts.Recovery;

public sealed record ClaimTradeGapCommand(string Source, Guid Lease, TimeSpan LeaseDuration);
