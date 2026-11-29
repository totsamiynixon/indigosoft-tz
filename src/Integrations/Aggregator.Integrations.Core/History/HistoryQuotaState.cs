namespace Aggregator.Integrations.Core.History;

public sealed class HistoryQuotaState(int limit)
{
    internal SemaphoreSlim Gate { get; } = new(1);
    internal long Window { get; set; } = -1;
    internal int Used { get; set; }
    public int Limit { get; set; } = limit;
    internal DateTimeOffset Next { get; set; }
}
