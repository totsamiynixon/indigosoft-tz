namespace Aggregator.Ingestion.Reading.Connections;

internal sealed record ProviderSession(ProviderConnection Connection, CancellationTokenSource Cts, Task<SessionEnd> Run, long OpenedAt);
