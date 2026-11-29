using Aggregator.Modules.Ticks.Contracts.Queries;

namespace Aggregator.Modules.Ticks.Postgres.Queries;

internal sealed record TickRow(
    string ProviderId,
    string TradeId,
    string Ticker,
    decimal Price,
    decimal Volume,
    DateTime TradedAt,
    DateTime ReceivedAt,
    long? TradeSequence)
{
    public const string Columns =
        "provider_id AS ProviderId, trade_id AS TradeId, ticker, price, volume, traded_at AS TradedAt, received_at AS ReceivedAt, trade_seq AS TradeSequence";

    public TickDto ToDto() => new(ProviderId, TradeId, Ticker, Price, Volume, TradedAt, ReceivedAt) { TradeSequence = TradeSequence };
}
