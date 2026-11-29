namespace Aggregator.Modules.Ticks.Contracts.Queries;

public sealed record TickDto(
    string ProviderId,
    string TradeId,
    string Ticker,
    decimal Price,
    decimal Volume,
    DateTimeOffset TradedAtUtc,
    DateTimeOffset ReceivedAtUtc)
{
    public long? TradeSequence { get; init; }
}
