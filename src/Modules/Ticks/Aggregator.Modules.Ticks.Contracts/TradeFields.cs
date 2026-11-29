namespace Aggregator.Modules.Ticks.Contracts;

public sealed record TradeFields(string Ticker, decimal Price, decimal Volume, decimal ExchangeTime, string Side, string OrderType, string Misc);
