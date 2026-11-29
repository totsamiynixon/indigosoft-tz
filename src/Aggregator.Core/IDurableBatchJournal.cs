namespace Aggregator.Core;

/// <summary>Durable admission and ordered recovery for the multi-commit store.</summary>
public interface IDurableBatchJournal<TBatch, TResult> where TBatch : class
{
    Task<IJournalEntry<TBatch>> AcquireAsync(TBatch command,
        Func<TBatch, CancellationToken, Task<TResult>> recover, CancellationToken cancellationToken);

    bool TryAppend(TBatch command);

    Task<TBatch?> PendingAsync(CancellationToken cancellationToken);
}
