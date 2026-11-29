namespace Aggregator.Modules.Ticks.Contracts.Queries;

public sealed record HistoryAnchor(string TradeId, DateTimeOffset TradedAt);
