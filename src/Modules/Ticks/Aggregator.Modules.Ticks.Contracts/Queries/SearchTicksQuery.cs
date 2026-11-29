namespace Aggregator.Modules.Ticks.Contracts.Queries;

/// <summary>Keyset pagination ordered by (TradedAtUtc, ProviderId, TradeId). <see cref="After"/> is the opaque cursor from the previous page.</summary>
public sealed record SearchTicksQuery(
    string? ProviderId = null,
    DateTimeOffset? FromUtc = null,
    DateTimeOffset? ToUtc = null,
    string? Ticker = null,
    string? After = null,
    int Limit = 100) : TickQuery<TickPage>;
