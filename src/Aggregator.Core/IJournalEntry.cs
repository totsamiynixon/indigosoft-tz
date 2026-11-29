namespace Aggregator.Core;

public interface IJournalEntry<out TBatch> : IDisposable
{
    TBatch Batch { get; }
    void Complete();
}
