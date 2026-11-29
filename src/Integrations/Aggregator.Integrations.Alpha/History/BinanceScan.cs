namespace Aggregator.Integrations.Alpha.History;

internal sealed record BinanceScan(Guid Generation, long? From, long? Until);
