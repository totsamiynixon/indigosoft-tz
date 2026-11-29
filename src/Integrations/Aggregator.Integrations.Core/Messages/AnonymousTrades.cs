using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Core.Messages;

public sealed record AnonymousTrades(string Pair, bool IsSnapshot, IReadOnlyList<TradeFields> Trades, DateTimeOffset ReceivedAt);
