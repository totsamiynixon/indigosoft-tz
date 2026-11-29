using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Writing.Batching;
using Aggregator.Ingestion.Writing.Buffering;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Writing;

/// <summary>
/// The single consumer of the ingestion queue: collect a batch, assemble the idempotent command, store it (database or disk buffer).
/// A second task replays the disk buffer meanwhile (also what a previous run left behind). Both tasks are owned here and awaited.
/// <para>
/// Shutdown: the queue is completed (by the readers, or here when the host stops this service) and the writer drains it. Once the host
/// has asked it to stop it has DrainTimeout left; whatever is not written by then is persisted to the disk buffer, in order,
/// and replayed by the next start.
/// </para>
/// </summary>
internal sealed class BatchWriter(
    IIngestionQueue queue,
    BatchCollector collector,
    BufferingPolicy policy,
    IOptions<WritingOptions> options,
    TimeProvider time,
    ILogger<BatchWriter> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Cancelled DrainTimeout after the stop request (or when the replay fails): from then on everything in hand goes to disk.
        using var work = new CancellationTokenSource(Timeout.InfiniteTimeSpan, time);
        await using var stopRegistration = stoppingToken.Register(() => BeginDrain(work));

        var replay = ReplayAsync(work);
        try
        {
            await WriteQueueAsync(work.Token);
            await policy.WaitUntilDrainedAsync(work.Token);
        }
        catch (OperationCanceledException) when (work.IsCancellationRequested)
        {
            logger.BufferNotDrained();
        }
        finally
        {
            await work.CancelAsync();
            await replay;
        }
    }

    private void BeginDrain(CancellationTokenSource work)
    {
        queue.Complete();
        work.CancelAfter(options.Value.DrainTimeout);
    }

    /// <summary>Runs the disk buffer replay. Its only normal end is cancellation; a failure stops the writer too, loudly.</summary>
    private async Task ReplayAsync(CancellationTokenSource work)
    {
        try
        {
            await policy.RunDrainAsync(work.Token);
        }
        catch (OperationCanceledException) when (work.IsCancellationRequested)
        {
            // The replay was asked to stop.
        }
        catch (Exception ex)
        {
            logger.ReplayFailed(ex);
            await work.CancelAsync();
            throw;
        }
    }

    private async Task WriteQueueAsync(CancellationToken cancellationToken)
    {
        var batch = new List<IngestItem>(options.Value.MaxBatchSize);
        TickBatch? inFlight = null;
        try
        {
            while (await collector.CollectAsync(batch, cancellationToken))
            {
                using var activity = WritingTelemetry.StartBatchSpan("tick.batch.write", batch.Count);
                inFlight = BatchAssembler.Assemble(batch) with { ValidatedAtUtc = time.GetUtcNow() };
                if (Aggregator.Core.LabTrace.Enabled) Aggregator.Core.LabTrace.Write("batch.formed", new { batch = inFlight.CommandId, items = batch, depth = queue.Count });
                await policy.SubmitAsync(inFlight, cancellationToken);
                inFlight = null;
                batch.Clear();
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            SpillUnwritten(batch, inFlight);
        }
        catch (Exception ex)
        {
            // A bug, not a database failure (those are retried inside the store). The host stops; nothing in hand may be lost with it.
            logger.WriteLoopFailed(ex);
            SpillUnwritten(batch, inFlight);
            throw;
        }
    }

    /// <summary>
    /// The write path is stopping: persist what is in hand and what is still queued, in order. After the first batch that cannot be
    /// persisted none may follow, or its checkpoint would run ahead of the lost data (providers with a sequence then backfill it).
    /// </summary>
    private void SpillUnwritten(List<IngestItem> inHand, TickBatch? inFlight)
    {
        if (inFlight is not null)
        {
            inHand.Clear(); // Keep the exact command and ID already offered to the store.
        }

        queue.Complete();
        while (queue.Reader.TryRead(out var item))
        {
            inHand.Add(item);
        }

        var spilled = 0;
        var lost = 0;
        var commands = inHand.Chunk(options.Value.MaxBatchSize)
            .Select(chunk => BatchAssembler.Assemble(chunk) with { ValidatedAtUtc = time.GetUtcNow() });
        if (inFlight is not null)
        {
            commands = commands.Prepend(inFlight);
        }

        foreach (var command in commands)
        {
            var items = command.ItemCount();
            if (lost == 0 && policy.TrySpill(command) == SpillResult.Spilled)
            {
                spilled += items;
            }
            else
            {
                lost += items;
            }
        }

        if (lost > 0)
        {
            WritingTelemetry.Lost.Add(lost);
            logger.UnwrittenLost(lost, spilled);
        }
        else if (spilled > 0)
        {
            logger.UnwrittenSpilled(spilled);
        }
    }
}
