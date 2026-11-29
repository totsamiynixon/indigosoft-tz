namespace Aggregator.Modules.Ticks.Postgres.Queries;

internal sealed record HistoryAnchorRow(string TradeId, DateTime TradedAt);
