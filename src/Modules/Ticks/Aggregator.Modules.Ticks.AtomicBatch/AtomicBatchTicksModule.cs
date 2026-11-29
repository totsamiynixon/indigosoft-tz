using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Postgres.Storage;
using Aggregator.Modules.Ticks.AtomicBatch.Contracts;

namespace Aggregator.Modules.Ticks.AtomicBatch;

internal sealed class AtomicBatchTicksModule(BatchTransactions transactions, TimeProvider clock) : IAtomicBatchTicksModule
{
    public Task<BatchOutcome> ExecuteAsync(StoreTickBatchCommand command, CancellationToken cancellationToken = default) =>
        transactions.CommitAsync(async sql =>
        {
            var batch = command.Batch;
            var result = await sql.StoreTicksAsync(batch.Records, batch.Rejected,
                batch.ValidatedAtUtc ?? clock.GetUtcNow(), cancellationToken);
            await sql.StoreRejectedAsync(result.Rejections, cancellationToken);
            await sql.ConfirmTradesAsync(batch.Records, batch.Rejected, cancellationToken);
            await sql.AdvanceCheckpointAsync(batch.Checkpoints, cancellationToken);
            return result.Outcome;
        }, cancellationToken);
}
