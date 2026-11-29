namespace Aggregator.Ingestion.Reading.Connections;

internal readonly record struct ReconnectDecision(TimeSpan Delay, bool NeedsAttention);
