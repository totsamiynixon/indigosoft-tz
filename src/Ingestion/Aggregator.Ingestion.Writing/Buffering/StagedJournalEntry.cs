using Aggregator.Core;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Buffering;

internal sealed class StagedJournalEntry(DiskBuffer journal, BufferedBatch head) : IJournalEntry<TickBatch>
{
    public TickBatch Batch => head.Command;
    public void Complete() => journal.Commit(head);
    public void Dispose() => journal.Dispose();
}
