namespace Aggregator.Modules.Ticks.Contracts.Recovery;

public sealed record TradeGapAttempt(long Id, long First, long Last, int EmptyAttempts);
