namespace Aggregator.Ingestion.Reading;

/// <summary>Settings of the provider-reading side (configuration section "Ingestion:Reading").</summary>
public sealed class ReadingOptions
{
    public const string SectionName = "Ingestion:Reading";

    public TimeSpan HistoryFallbackDelay { get; set; } = TimeSpan.FromSeconds(2);
    public TimeSpan HistoryPollInterval { get; set; } = TimeSpan.FromSeconds(3);

    public TimeSpan ReconnectBaseDelay { get; set; } = TimeSpan.FromMilliseconds(500);
    public TimeSpan ReconnectMaxDelay { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>The backoff restarts from the base delay only after a connection stayed up this long.</summary>
    public TimeSpan StableConnectionThreshold { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Items a provider reader may hold between its socket and its processing (sequence check, gap fill, enqueue).
    /// Live frames wait here while a REST backfill runs or the ingestion queue is full; when it is full the socket is not read.
    /// </summary>
    public int BackfillLiveBufferCapacity { get; set; } = 10_000;
}
