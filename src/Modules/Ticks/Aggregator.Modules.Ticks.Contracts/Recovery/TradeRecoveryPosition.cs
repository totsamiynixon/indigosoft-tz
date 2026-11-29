namespace Aggregator.Modules.Ticks.Contracts.Recovery;

public sealed record TradeRecoveryPosition(long? CollectionStart, long Confirmed, long HighestKnown, IReadOnlyList<MissingTradeRange> Missing);
