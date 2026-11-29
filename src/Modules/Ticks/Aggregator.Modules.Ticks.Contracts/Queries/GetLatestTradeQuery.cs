namespace Aggregator.Modules.Ticks.Contracts.Queries;

public sealed record GetLatestTradeQuery(string Source, string Pair) : TickQuery<HistoryAnchor?>;
