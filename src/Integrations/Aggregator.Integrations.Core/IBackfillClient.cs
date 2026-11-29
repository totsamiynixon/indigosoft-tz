namespace Aggregator.Integrations.Core;

/// <summary>REST backfill of a gap (only for providers with <see cref="ProviderCapabilities.HasBackfill"/>).</summary>
public interface IBackfillClient
{
    /// <summary>Returns items with sequence &gt;= <paramref name="fromSeq"/> (at most <paramref name="limit"/>), ascending.</summary>
    Task<BackfillPage> FetchAsync(long fromSeq, int limit, CancellationToken cancellationToken);
}
