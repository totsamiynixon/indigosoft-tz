using Aggregator.Core;
using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Writing.Batching;
using Aggregator.Ingestion.Writing.Persistence;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Writing.Buffering;

/// <summary>
/// Decides where a batch goes. Normally straight to the database. When the database has been failing for DiskBufferAfter the batch is
/// spilled to the disk buffer, and while that buffer is not empty every new batch goes there too (strict order); a background drain
/// replays it into the database. Only the single writer appends and only the drain removes, so the order is preserved and a checkpoint
/// (which travels with its batch) can never run ahead of data that exists only on disk.
/// </summary>
internal sealed class BufferingPolicy(
    ResilientBatchStore store,
    DiskBuffer buffer,
    IOptions<WritingOptions> options,
    TimeProvider time,
    ILogger<BufferingPolicy> logger,
    IDurableBatchJournal<TickBatch, BatchOutcome>? journal = null,
    IDeferredBatchQueue<TickBatch>? delivery = null) : IDiskRecovery
{
    private readonly TaskCompletionSource _journalRecovered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static readonly TimeSpan BufferRetryInterval = TimeSpan.FromSeconds(1);

    // One throttle, one key per message: a full buffer must not hide a failing disk.
    private readonly LogThrottle _bufferLog = new(time, WritingLog.ThrottleInterval);

    /// <summary>
    /// Stores the batch durably: in the database, or on disk when the database is down. When the disk buffer is full this waits,
    /// which is the backpressure towards the readers.
    /// </summary>
    public async Task SubmitAsync(TickBatch command, CancellationToken cancellationToken)
    {
        if (journal is not null)
        {
            await _journalRecovered.Task.WaitAsync(cancellationToken);
            await store.WriteAsync(command, cancellationToken);
            return;
        }

        if (!buffer.HasPending
            && await store.TryWriteAsync(command, options.Value.DiskBufferAfter, cancellationToken) is { } outcome)
        {
            CommitReporter.Report(command, outcome);
            return;
        }

        await SpillAsync(command, cancellationToken);
    }

    /// <summary>Appends without waiting (the shutdown path).</summary>
    public SpillResult TrySpill(TickBatch command)
    {
        try
        {
            if (!(journal?.TryAppend(command) ?? buffer.TryAppend(command)))
            {
                if (_bufferLog.TryAcquire(nameof(WritingLog.DiskBufferFull)))
                {
                    logger.DiskBufferFull(buffer.TotalBytes);
                }

                return SpillResult.Full;
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            WritingTelemetry.DiskBufferErrors.Add(1);
            if (_bufferLog.TryAcquire(nameof(WritingLog.DiskBufferAppendFailed)))
            {
                logger.DiskBufferAppendFailed(ex);
            }

            return SpillResult.Failed;
        }

        AggregatorTelemetry.DiskBuffered.Add(command.ItemCount());
        return SpillResult.Spilled;
    }

    /// <summary>Replays the disk buffer into the database, oldest first, until cancelled. Also replays what a previous run left behind.</summary>
    public async Task RunDrainAsync(CancellationToken cancellationToken)
    {
        while (journal is not null && await journal.PendingAsync(cancellationToken) is { } pending)
        {
            await store.WriteAsync(pending, cancellationToken);
        }

        _journalRecovered.TrySetResult();
        while (true)
        {
            var batch = await TakeAsync(cancellationToken);
            var items = batch.Command.ItemCount();

            using var activity = WritingTelemetry.StartBatchSpan("tick.batch.replay", items);

            var outcome = await store.WriteAsync(batch.Command, cancellationToken);
            if (delivery is null) CommitReporter.Report(batch.Command, outcome);
            buffer.Commit(batch);
            AggregatorTelemetry.DiskDrained.Add(items);

            if (!buffer.HasPending)
            {
                logger.DiskBufferDrained();
            }
        }
    }

    /// <summary>Completes when every batch in the disk buffer has been replayed into the database.</summary>
    public async Task WaitUntilDrainedAsync(CancellationToken cancellationToken)
    {
        await _journalRecovered.Task.WaitAsync(cancellationToken);
        while (true)
        {
            var nextCommit = buffer.Committed;
            if (!buffer.HasPending)
            {
                break;
            }

            await nextCommit.WaitAsync(cancellationToken);
        }
        while (delivery is not null && await delivery.PeekAsync(cancellationToken) is not null)
            await Task.Delay(TimeSpan.FromMilliseconds(100), time, cancellationToken);
    }

    private async Task SpillAsync(TickBatch command, CancellationToken cancellationToken)
    {
        var waited = false;
        while (true)
        {
            var nextCommit = buffer.Committed;
            switch (TrySpill(command))
            {
                case SpillResult.Spilled:
                    return;
                case SpillResult.Full:
                    if (!waited)
                    {
                        WritingTelemetry.DiskBufferFull.Add(1);
                        waited = true;
                    }

                    if (buffer.HasPending)
                    {
                        await nextCommit.WaitAsync(cancellationToken);
                        break;
                    }

                    // The last buffered entry has drained. No further disk commit can wake this writer.
                    // Retry the database with the same batch; there is no older entry to overtake.
                    var outcome = await store.TryWriteAsync(command, TimeSpan.Zero, cancellationToken);
                    if (outcome is not null)
                    {
                        CommitReporter.Report(command, outcome);
                        return;
                    }
                    await Task.Delay(BufferRetryInterval, time, cancellationToken);
                    break;
                case SpillResult.Failed:
                    await Task.Delay(BufferRetryInterval, time, cancellationToken);
                    break;
            }
        }
    }

    /// <summary>The next batch to replay; a disk read that fails is retried (the entry is still there).</summary>
    private async Task<BufferedBatch> TakeAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            try
            {
                return await buffer.TakeAsync(cancellationToken);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                WritingTelemetry.DiskBufferErrors.Add(1);
                if (_bufferLog.TryAcquire(nameof(WritingLog.DiskBufferReadFailed)))
                {
                    logger.DiskBufferReadFailed(ex);
                }

                await Task.Delay(BufferRetryInterval, time, cancellationToken);
            }
        }
    }
}
