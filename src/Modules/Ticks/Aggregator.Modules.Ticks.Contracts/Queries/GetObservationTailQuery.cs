namespace Aggregator.Modules.Ticks.Contracts.Queries;

public sealed record GetObservationTailQuery(string Source, string Pair, int Depth) : TickQuery<IReadOnlyList<TradeFields>>;
