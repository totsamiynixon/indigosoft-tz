using Aggregator.Core;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Postgres.Storage;
using Dapper;

namespace Aggregator.Modules.Ticks.Staged;

internal sealed class StagedTickBatch(TickBatch batch, BatchTransactions transactions, IJournalEntry<TickBatch>? entry) : IDisposable
{
    public Guid Id => batch.CommandId;

    private enum Stage { Ticks, Rejected, Checkpoint, Completed }
    private Stage _next;
    private TickWriteResult? _result;

    public Task StoreTicksAsync(CancellationToken cancellationToken = default) =>
        RunStageAsync(Stage.Ticks, Stage.Rejected, async () =>
        {
            _result = await transactions.CommitAsync(async sql =>
            {
                var sources = batch.Records.Select(r => r.ProviderId).Concat(batch.Rejected.Select(r => r.ProviderId))
                    .Concat(batch.Checkpoints.Keys).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
                // This claim survives connection loss after phase one, including a handover to another writer.
                const string claim = """
                    INSERT INTO pending_stream_batches AS pending (provider_id, batch_id)
                    SELECT provider, @BatchId FROM unnest(@Sources) AS streams(provider)
                    ON CONFLICT (provider_id) DO UPDATE SET batch_id = EXCLUDED.batch_id
                    WHERE pending.batch_id = EXCLUDED.batch_id
                    """;
                var claimed = await sql.Transaction.Connection!.ExecuteAsync(new CommandDefinition(claim,
                    new { Sources = sources, BatchId = batch.CommandId }, sql.Transaction, cancellationToken: cancellationToken));
                if (claimed != sources.Length)
                {
                    throw new InvalidOperationException("Another unfinished batch owns a source. Replay its journal before advancing this batch.");
                }

                return await sql.StoreTicksAsync(batch.Records, batch.Rejected, batch.ValidatedAtUtc!.Value, cancellationToken);
            }, cancellationToken);
        });

    public Task StoreRejectedAsync(CancellationToken cancellationToken = default) =>
        RunStageAsync(Stage.Rejected, Stage.Checkpoint, () => transactions.CommitAsync(async sql =>
        {
            await sql.StoreRejectedAsync(_result!.Rejections, cancellationToken);
            return _result.Outcome;
        }, cancellationToken));

    public async Task<BatchOutcome> AdvanceCheckpointAsync(CancellationToken cancellationToken = default)
    {
        await RunStageAsync(Stage.Checkpoint, Stage.Completed, async () =>
        {
            await transactions.CommitAsync(async sql =>
            {
                await sql.ConfirmTradesAsync(batch.Records, batch.Rejected, cancellationToken);
                await sql.AdvanceCheckpointAsync(batch.Checkpoints, cancellationToken);
                return await sql.Transaction.Connection!.ExecuteAsync(new CommandDefinition(
                    "DELETE FROM pending_stream_batches WHERE batch_id = @BatchId",
                    new { BatchId = batch.CommandId }, sql.Transaction, cancellationToken: cancellationToken));
            }, cancellationToken);
            if (LabTrace.Enabled) LabTrace.Write("db.stage", new { batch = batch.CommandId, stage = Stage.Checkpoint.ToString() });
            entry?.Complete();
        });
        return _result!.Outcome;
    }

    // The scoped module serializes access. Journal replay has a single owner under the file lock.
    private async Task RunStageAsync(Stage expected, Stage next, Func<Task> write)
    {
        if (_next != expected) throw new InvalidOperationException($"Expected stage {_next}, received {expected}.");
        await write();
        if (LabTrace.Enabled && expected != Stage.Checkpoint) LabTrace.Write("db.stage", new { batch = batch.CommandId, stage = expected.ToString() });
        _next = next;
    }

    public void Dispose() => entry?.Dispose();
}
