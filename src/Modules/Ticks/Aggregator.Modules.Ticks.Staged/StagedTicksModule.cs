using System.Text.Json;
using Aggregator.Core;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Postgres.Storage;
using Aggregator.Modules.Ticks.Staged.Contracts;
using Dapper;

namespace Aggregator.Modules.Ticks.Staged;

internal sealed class StagedTicksModule(
    IDurableBatchJournal<TickBatch, BatchOutcome> input,
    IDeferredBatchQueue<TickBatch> delivery,
    BatchTransactions transactions) : IStagedTicksModule
{
    public async Task<BatchOutcome> ExecuteAsync(StoreTicksCommand command, CancellationToken cancellationToken)
    {
        using var entry = await input.AcquireAsync(command.Batch, StoreAndHandOffAsync, cancellationToken);
        var outcome = await StoreAndHandOffAsync(entry.Batch, cancellationToken);
        entry.Complete();
        return outcome;
    }

    private async Task<BatchOutcome> StoreAndHandOffAsync(TickBatch batch, CancellationToken ct)
    {
        var (ticket, outcome, insertedTrades) = await transactions.CommitAsync(async sql =>
        {
            // Tickets must reflect commit order, including writers with independent input journals.
            await ExecuteAsync(sql, "SELECT pg_advisory_xact_lock(19725609, 1)", null, ct);
            var existing = await sql.Transaction.Connection!.QuerySingleOrDefaultAsync<AdmissionReceipt>(Command(sql,
                "SELECT ticket, receipt FROM pending_stream_batches WHERE batch_id = @CommandId", new { batch.CommandId }, ct));
            if (existing?.Receipt is { } receipt)
                return (existing.Ticket, JsonSerializer.Deserialize<BatchOutcome>(receipt)!, null);

            var result = await sql.StoreTicksAsync(batch.Records, batch.Rejected, batch.ValidatedAtUtc!.Value, ct);
            // Keep the bad payloads off the trade database. A committed ticket always has
            // the exact input rejections and conflicts on disk before it can be published.
            await delivery.PrepareAsync(batch with { Rejected = result.Rejections }, ct);
            const string save = """
                INSERT INTO pending_stream_batches(batch_id, receipt) VALUES (@CommandId, @Receipt)
                ON CONFLICT (batch_id) DO UPDATE SET receipt = EXCLUDED.receipt
                RETURNING ticket
                """;
            var ticket = await sql.Transaction.Connection!.QuerySingleAsync<long>(Command(sql, save,
                new { batch.CommandId, Receipt = JsonSerializer.SerializeToUtf8Bytes(result.Outcome) }, ct));
            return (ticket, result.Outcome, result.InsertedTrades);
        }, ct);
        if (LabTrace.Enabled) LabTrace.Write("db.stage", new { batch = batch.CommandId, stage = "Ticks", records = insertedTrades });
        // A crash here leaves both the input journal and the prepared file intact.
        delivery.Publish(ticket, batch.CommandId);
        return outcome;
    }

    public async Task ExecuteAsync(StoreRejectedCommand command, CancellationToken ct)
    {
        var batch = await HeadAsync(command.BatchId, ct);
        await transactions.CommitAsync(async sql =>
        {
            var stored = await sql.Transaction.Connection!.QuerySingleOrDefaultAsync<bool?>(Command(sql,
                "SELECT rejected_stored FROM pending_stream_batches WHERE ticket = @Ticket AND batch_id = @BatchId FOR UPDATE", new { batch.Ticket, command.BatchId }, ct));
            if (stored == false)
            {
                await sql.StoreRejectedAsync([.. batch.Batch.Rejected], ct);
                await ExecuteAsync(sql, "UPDATE pending_stream_batches SET rejected_stored = true WHERE batch_id = @BatchId", command, ct);
            }
            return true;
        }, ct);
        Trace(command.BatchId, "Rejected");
    }

    public async Task<BatchOutcome> ExecuteAsync(AdvanceCheckpointCommand command, CancellationToken ct)
    {
        var batch = await HeadAsync(command.BatchId, ct);
        var outcome = await transactions.CommitAsync(async sql =>
        {
            const string lookup = """
                SELECT receipt, rejected_stored AS Stored,
                    ticket = (SELECT min(ticket) FROM pending_stream_batches) AS Oldest
                FROM pending_stream_batches WHERE ticket = @Ticket AND batch_id = @BatchId FOR UPDATE
                """;
            var row = await sql.Transaction.Connection!.QuerySingleOrDefaultAsync<PendingReceipt>(Command(sql, lookup, new { batch.Ticket, command.BatchId }, ct));
            if (row is null) return new BatchOutcome(0, 0, 0, 0); // Lost commit reply or concurrent recovery.
            if (!row.Stored || !row.Oldest)
                throw new InvalidOperationException("The checkpoint must wait for earlier batches and for quarantine.");
            await sql.ConfirmTradesAsync(batch.Batch.Records, batch.Batch.Rejected, ct);
            await sql.AdvanceCheckpointAsync(batch.Batch.Checkpoints, ct);
            await ExecuteAsync(sql, "DELETE FROM pending_stream_batches WHERE batch_id = @BatchId", command, ct);
            return JsonSerializer.Deserialize<BatchOutcome>(row.Receipt)!;
        }, ct);
        Trace(command.BatchId, "Checkpoint");
        await delivery.CompleteAsync(batch.Ticket, command.BatchId, ct);
        return outcome;
    }

    private async Task<DeferredBatch<TickBatch>> HeadAsync(Guid id, CancellationToken ct)
    {
        var head = await delivery.PeekAsync(ct);
        return head?.Batch.CommandId == id ? head : throw new InvalidOperationException("This batch is not at the head of the delivery queue.");
    }

    private static CommandDefinition Command(BatchWriteSteps sql, string text, object? args, CancellationToken ct) =>
        new(text, args, sql.Transaction, cancellationToken: ct);

    private static Task<int> ExecuteAsync(BatchWriteSteps sql, string text, object? args, CancellationToken ct) =>
        sql.Transaction.Connection!.ExecuteAsync(Command(sql, text, args, ct));

    private static void Trace(Guid batchId, string stage)
    {
        if (LabTrace.Enabled) LabTrace.Write("db.stage", new { batch = batchId, stage });
    }
}
