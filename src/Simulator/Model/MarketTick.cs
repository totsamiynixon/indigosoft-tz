namespace Simulator.Model;

internal sealed record MarketTick(long TradeId, string Ticker, decimal Price, decimal Volume, DateTimeOffset TradedAt)
{
    public long? TradeSequence { get; init; }
    public long HistoryCursor { get; init; }
}
