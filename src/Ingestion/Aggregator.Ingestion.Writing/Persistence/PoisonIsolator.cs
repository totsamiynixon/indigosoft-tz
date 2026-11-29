using Aggregator.Core;
using Aggregator.Ingestion.Writing.Batching;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Writing.Persistence;

/// <summary>
/// Deals with a batch that cannot be written because of its data: bisects it until the poison records are isolated, quarantines
/// each of them (reason poison_record) and writes everything else. The checkpoints go last, once all the data is durable,
/// so they never run ahead of it.
/// </summary>
internal sealed class PoisonIsolator(TimeProvider time, ILogger<PoisonIsolator> logger)
{
    private static readonly BatchOutcome Nothing = new(0, 0, 0, 0);

    private readonly LogThrottle _poisonLog = new(time, WritingLog.ThrottleInterval);

    /// <param name="batch">The batch that just failed with a data error.</param>
    /// <param name="cause">That data error.</param>
    public async Task<BatchOutcome> WriteAsync(
        TickBatch batch,
        Exception cause,
        RetryingWrite write,
        CancellationToken cancellationToken)
    {
        logger.Bisecting(WriteErrors.CodeOf(cause), batch.ItemCount());
        var outcome = await IsolateAsync(batch.WithoutCheckpoints(), cause, write, cancellationToken);

        if (batch.Checkpoints.Count > 0)
        {
            await write(batch.CheckpointsOnly(), cancellationToken);
        }

        return outcome;
    }

    private async Task<BatchOutcome> IsolateAsync(
        TickBatch part,
        Exception cause,
        RetryingWrite write,
        CancellationToken cancellationToken)
    {
        if (part.ItemCount() == 1)
        {
            return await QuarantineAsync(part, cause, write, cancellationToken);
        }

        var (first, second) = part.Halve();
        return Merge(
            await TryWriteAsync(first, write, cancellationToken),
            await TryWriteAsync(second, write, cancellationToken));
    }

    private async Task<BatchOutcome> TryWriteAsync(
        TickBatch part,
        RetryingWrite write,
        CancellationToken cancellationToken)
    {
        try
        {
            return await write(part, cancellationToken);
        }
        catch (Exception ex) when (WriteErrors.IsDataError(ex))
        {
            return await IsolateAsync(part, ex, write, cancellationToken);
        }
    }

    private async Task<BatchOutcome> QuarantineAsync(
        TickBatch single,
        Exception cause,
        RetryingWrite write,
        CancellationToken cancellationToken)
    {
        var poison = PoisonRejection(single, cause);
        var code = WriteErrors.CodeOf(cause);
        WritingTelemetry.Poisoned.Add(1);
        if (_poisonLog.TryAcquire(poison.ProviderId))
        {
            logger.PoisonRecord(poison.ProviderId, code);
        }

        try
        {
            return await write(BatchCommands.RejectionOnly(poison), cancellationToken);
        }
        catch (Exception ex) when (WriteErrors.IsDataError(ex))
        {
            // The database refuses even the quarantine row; nothing more can be done with this record.
            WritingTelemetry.Lost.Add(1);
            logger.PoisonNotQuarantined(ex, poison.ProviderId, code);
            return Nothing;
        }
    }

    private static RejectedRecord PoisonRejection(TickBatch single, Exception cause)
    {
        var reason = WriteErrors.Describe(cause);
        if (single.Records.Count == 1)
        {
            var record = single.Records[0];
            return Rejection(record.ProviderId, QuarantinePayload.Of(record), reason, record.ReceivedAtUtc) with { TradeSequence = record.TradeSequence };
        }

        var rejection = single.Rejected[0];
        return Rejection(rejection.ProviderId, QuarantinePayload.Of(rejection), reason, rejection.ReceivedAtUtc) with { TradeSequence = rejection.TradeSequence };
    }

    /// <summary>
    /// The receive time is normalised to UTC: a record that failed because of a timestamp offset must not make its own quarantine row
    /// fail for the same reason (the driver writes only offset 0).
    /// </summary>
    private static RejectedRecord Rejection(string providerId, string payload, string reason, DateTimeOffset receivedAt) =>
        new(providerId, payload, RejectReasonCodes.Poison, reason, receivedAt.ToUniversalTime());

    private static BatchOutcome Merge(BatchOutcome a, BatchOutcome b) => new(
        a.Inserted + b.Inserted,
        a.Duplicates + b.Duplicates,
        a.Conflicts + b.Conflicts,
        a.Quarantined + b.Quarantined);
}
