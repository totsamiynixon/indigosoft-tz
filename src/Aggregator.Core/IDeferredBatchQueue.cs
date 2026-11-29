namespace Aggregator.Core;

/// <summary>Durable FIFO for work handed from the trade writer to the quarantine writer.</summary>
public interface IDeferredBatchQueue<TBatch> where TBatch : class
{
    Task PrepareAsync(TBatch batch, CancellationToken cancellationToken);
    void Publish(long ticket, Guid batchId);
    Task<DeferredBatch<TBatch>?> PeekAsync(CancellationToken cancellationToken);
    Task CompleteAsync(long ticket, Guid batchId, CancellationToken cancellationToken);
}
