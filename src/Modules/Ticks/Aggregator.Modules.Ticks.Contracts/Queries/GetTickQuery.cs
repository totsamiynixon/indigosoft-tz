namespace Aggregator.Modules.Ticks.Contracts.Queries;

public sealed record GetTickQuery(string ProviderId, string TradeId) : TickQuery<TickDto?>;
