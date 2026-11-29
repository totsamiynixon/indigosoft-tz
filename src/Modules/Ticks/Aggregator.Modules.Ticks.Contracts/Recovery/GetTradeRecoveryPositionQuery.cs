using Aggregator.Modules.Ticks.Contracts.Queries;

namespace Aggregator.Modules.Ticks.Contracts.Recovery;

public sealed record GetTradeRecoveryPositionQuery(string Source) : TickQuery<TradeRecoveryPosition>;
