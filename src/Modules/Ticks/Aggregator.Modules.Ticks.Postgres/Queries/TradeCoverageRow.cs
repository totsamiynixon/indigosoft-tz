namespace Aggregator.Modules.Ticks.Postgres.Queries;

internal sealed class TradeCoverageRow
{
    public long CollectionStart { get; init; }
    public long Confirmed { get; init; }
    public long HighestKnown { get; init; }
    public long[] Starts { get; init; } = [];
    public long[] Ends { get; init; } = [];
}
