namespace Aggregator.Modules.Ticks.Contracts.Recovery;

public sealed record FinishTradeGapCommand(long Id, Guid Lease, TradePageOutcome Outcome, TimeSpan RetryDelay, TimeSpan EmptyLifetime);
