namespace Aggregator.Modules.Ticks.Contracts;

/// <summary>Natural key of a Tick: the provider plus the adapter's stable storage identifier. Used for deduplication everywhere.</summary>
public readonly record struct TickKey(string ProviderId, string TradeId)
{
    public override string ToString() => $"{ProviderId}/{TradeId}";
}
