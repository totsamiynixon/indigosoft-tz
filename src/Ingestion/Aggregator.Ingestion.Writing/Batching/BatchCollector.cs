using Aggregator.Ingestion.Core;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Writing.Batching;

/// <summary>
/// Collects the next batch from the queue: up to MaxBatchSize items, or whatever arrives within MaxBatchDelay of the first one
/// (measured with the injected clock). When the window closes, everything already available is still taken, up to the maximum.
/// </summary>
internal sealed class BatchCollector(IIngestionQueue queue, IOptions<WritingOptions> options, TimeProvider time)
{
    /// <summary>
    /// Fills <paramref name="batch"/>, which the caller owns: items taken before a cancellation stay in it, so none is lost.
    /// Returns false when the queue is completed and empty.
    /// </summary>
    public async ValueTask<bool> CollectAsync(List<IngestItem> batch, CancellationToken cancellationToken)
    {
        var maxSize = options.Value.MaxBatchSize;

        while (batch.Count == 0)
        {
            if (!await queue.Reader.WaitToReadAsync(cancellationToken))
            {
                return false;
            }

            TakeAvailable(batch, maxSize);
        }

        if (batch.Count < maxSize)
        {
            await FillUntilWindowClosesAsync(batch, maxSize, cancellationToken);
        }

        return true;
    }

    private async ValueTask FillUntilWindowClosesAsync(List<IngestItem> batch, int maxSize, CancellationToken cancellationToken)
    {
        using var window = new CancellationTokenSource(options.Value.MaxBatchDelay, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, window.Token);
        try
        {
            while (batch.Count < maxSize && await queue.Reader.WaitToReadAsync(linked.Token))
            {
                TakeAvailable(batch, maxSize);
            }
        }
        catch (OperationCanceledException) when (window.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            // The window closed: flush what is there.
        }

        TakeAvailable(batch, maxSize);
    }

    private void TakeAvailable(List<IngestItem> batch, int maxSize)
    {
        while (batch.Count < maxSize && queue.Reader.TryRead(out var item))
        {
            batch.Add(item);
        }
    }
}
