using System.Diagnostics;
using Aggregator.Core;
using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Reading.History;
using Aggregator.Integrations.Core.Messages;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Reading;

/// <summary>
/// The single consumer of one provider's live buffer: sequence tracking (with gap fill) and enqueueing.
/// Items arrive strictly one at a time, so the tracker needs no locking. A full <see cref="IIngestionQueue"/> blocks here,
/// the live buffer fills up and finally the socket reader pauses: nothing is dropped.
/// <para>
/// A provider without sequence numbers (<paramref name="tracker"/> is null) offers no way to measure what a reconnect lost:
/// snapshots can recover an overlap, while missed live data outside the snapshot is unobservable.
/// </para>
/// </summary>
/// <param name="tracker">Null for a provider without sequence numbers.</param>
internal sealed class ItemProcessor(
    string providerId,
    SequenceTracker? tracker,
    GapFiller gapFiller,
    ObservationWindow? window,
    IIngestionQueue queue,
    LogThrottle log,
    ILogger logger,
    AdmissionCounter admissions)
{
    private const string QuarantineLogKey = "quarantined";

    private readonly TagList _tags = new() { { "provider", providerId } };

    /// <param name="receiving">
    /// Cancelled when the reader is asked to stop: a gap fill in progress is abandoned. The checkpoint then stays before the gap
    /// (nothing after it was enqueued), so the next start fetches it again.
    /// </param>
    /// <param name="abort">Cancelled at the hand-over deadline: an item that waits for room in the queue is abandoned.</param>
    public async ValueTask ProcessAsync(ParsedItem item, CancellationToken receiving, CancellationToken abort)
    {
        if (item.Anonymous is { } frame)
        {
            await window!.AcceptAsync(frame, abort);
            return;
        }

        if (tracker is not null && item is { Epoch: { } epoch, Seq: { } seq })
        {
            var observation = tracker.Observe(epoch, seq);
            if (observation.EpochChanged)
            {
                logger.EpochChanged(providerId, epoch);
            }

            if (observation.HasGap)
            {
                await FillGapAsync(epoch, observation, receiving, abort);
            }
        }

        await DeliverAsync(item, abort);
    }

    private async Task FillGapAsync(long epoch, SequenceObservation gap, CancellationToken receiving, CancellationToken abort)
    {
        AggregatorTelemetry.SeqGaps.Add(1, _tags);
        logger.SequenceGap(providerId, gap.GapFrom, gap.GapTo);
        await gapFiller.FillAsync(epoch, gap.GapFrom, gap.GapTo, item => DeliverBackfilledAsync(item, abort), receiving);
    }

    /// <summary>Backfilled items skip the sequence tracker (their sequence is already accounted for) but are otherwise treated as live ones.</summary>
    private ValueTask DeliverBackfilledAsync(ParsedItem item, CancellationToken abort)
    {
        return ProcessRecoveredAsync(item, abort);
    }

    public ValueTask ProcessRecoveredAsync(ParsedItem item, CancellationToken ct)
    {
        admissions.Receive(item, live: false);
        return item.Anonymous is { } frame
            ? window!.AcceptAsync(frame, ct, live: false)
            : DeliverAsync(item, ct, live: false);
    }

    private async ValueTask DeliverAsync(ParsedItem item, CancellationToken abort, bool live = true)
    {
        if (item.Rejection is { } rejection)
        {
            AggregatorTelemetry.Malformed.Add(1, new KeyValuePair<string, object?>("provider", providerId), new KeyValuePair<string, object?>("reason", rejection.ReasonCode));
            if (log.TryAcquire(QuarantineLogKey))
            {
                logger.Quarantined(providerId, rejection.ReasonCode, rejection.Reason);
            }
        }

        await queue.EnqueueAsync(new IngestItem(providerId, item.Record, item.Rejection, item.Epoch, item.Seq), abort);
        if (live) admissions.Complete();
    }
}
