namespace Aggregator.Ingestion.Reading;

/// <summary>The long-running reading loop of one provider: what the supervisor starts and stops.</summary>
internal interface IProviderReader
{
    /// <summary>True while a connection to the provider is established (feeds the connection-state gauge).</summary>
    bool IsConnected { get; }

    /// <summary>
    /// Reads until <paramref name="stop"/> is cancelled, then finishes the items already received and returns.
    /// <paramref name="abort"/> cuts that short. Never throws because of provider or network failures.
    /// </summary>
    Task RunAsync(CancellationToken stop, CancellationToken abort);
}
