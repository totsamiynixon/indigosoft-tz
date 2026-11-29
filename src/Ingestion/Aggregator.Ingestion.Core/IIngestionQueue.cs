using System.Threading.Channels;

namespace Aggregator.Ingestion.Core;

/// <summary>
/// The bounded channel between readers (many writers) and the batch writer (single reader).
/// Full = EnqueueAsync waits (backpressure to the socket); items are never dropped.
/// </summary>
public interface IIngestionQueue
{
    ValueTask EnqueueAsync(IngestItem item, CancellationToken cancellationToken);

    ChannelReader<IngestItem> Reader { get; }

    int Count { get; }

    int Capacity { get; }

    /// <summary>Stop accepting (shutdown): the writer drains what is left, then finishes.</summary>
    void Complete();
}
