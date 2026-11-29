using System.Diagnostics;
using Aggregator.Core;
using Aggregator.Ingestion.Reading.Connections;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Integrations.Core;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Reading.History;

/// <summary>
/// Resolves a missing sequence range: fetches it through the provider's REST backfill and delivers it in order or, when the provider
/// has no backfill or no longer retains the range, accounts for it as lost (counted and logged with the range, never silent).
/// While it runs, the live frames wait in the reader's bounded buffer and reading pauses when that is full.
/// A failing backfill is retried with backoff for as long as the reader runs.
/// </summary>
internal sealed class GapFiller(string providerId, IBackfillClient? client, ReconnectPolicy policy, LogThrottle log, TimeProvider time, ILogger logger)
{
    internal const int PageLimit = 1000;

    private const string FailureLogKey = "backfill-failed";

    private readonly TagList _tags = new() { { "provider", providerId } };

    /// <param name="epoch">Epoch the gap belongs to; a page of another epoch means the provider restarted and the range is gone.</param>
    /// <param name="deliver">Takes the fetched items in ascending order. Its own cancellation (not the one below) decides how long it may block.</param>
    /// <param name="cancellationToken">Interrupts fetching and the pauses between retries: the gap is then left for the next start to fetch.</param>
    public async Task FillAsync(long epoch, long from, long to, Func<ParsedItem, ValueTask> deliver, CancellationToken cancellationToken)
    {
        if (client is null)
        {
            CountLost(from, to);
            return;
        }

        using var activity = AggregatorTelemetry.ActivitySource.StartActivity("provider.backfill");
        activity?.SetTag("provider", providerId);
        activity?.SetTag("seq.from", from);
        activity?.SetTag("seq.to", to);

        var failures = 0;
        while (from <= to)
        {
            BackfillPage page;
            try
            {
                page = await client.FetchAsync(from, PageLimit, cancellationToken);
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                await WaitBeforeRetryAsync(ex, from, to, failures++, cancellationToken);
                continue;
            }

            failures = 0;
            if (page.Epoch is { } pageEpoch && pageEpoch != epoch)
            {
                CountLost(from, to);
                return;
            }

            if (page.OldestAvailableSeq is { } oldest && oldest > from)
            {
                CountLost(from, Math.Min(oldest - 1, to));
                from = oldest;
                if (from > to)
                {
                    return;
                }
            }

            var next = await DeliverPageAsync(page, from, to, deliver);
            if (next == from || !page.HasMore)
            {
                CountLost(next, to);
                return;
            }

            from = next;
        }
    }

    /// <summary>
    /// Delivers the items of the page that belong to [from, to] and returns the next sequence to ask for. A hole between two
    /// delivered items is a range the provider no longer has: lost, like one older than its retention.
    /// </summary>
    private async Task<long> DeliverPageAsync(BackfillPage page, long from, long to, Func<ParsedItem, ValueTask> deliver)
    {
        var next = from;
        var delivered = 0;

        // Items without a sequence are quarantine entries of unreadable items: they belong to no range and are never dropped.
        foreach (var item in page.Items.Where(i => i.Seq is null || (i.Seq >= from && i.Seq <= to)).OrderBy(i => i.Seq))
        {
            if (item.Seq is { } seq)
            {
                CountLost(next, seq - 1);
                next = Math.Max(next, seq + 1);
            }

            await deliver(item);
            delivered++;
        }

        AggregatorTelemetry.Backfilled.Add(delivered, _tags);
        return next;
    }

    private async Task WaitBeforeRetryAsync(Exception exception, long from, long to, int failures, CancellationToken cancellationToken)
    {
        ReaderMetrics.BackfillFailures.Add(1, _tags);
        var (kind, retryAfter) = exception switch
        {
            BackfillException { StatusCode: 401 or 403 } => (FailureKind.Fatal, (TimeSpan?)null),
            BackfillException { RetryAfter: { } pause } => (FailureKind.RateLimited, pause),
            _ => (FailureKind.Transient, null),
        };

        var decision = policy.Decide(failures, kind, retryAfter);
        if (decision.NeedsAttention)
        {
            AggregatorTelemetry.NeedsAttention.Add(1, _tags);
            logger.BackfillNeedsAttention(providerId, from, to, exception);
        }
        else if (log.TryAcquire(FailureLogKey))
        {
            logger.BackfillFailed(providerId, from, to, failures + 1, exception);
        }

        await Task.Delay(decision.Delay, time, cancellationToken);
    }

    private void CountLost(long from, long to)
    {
        if (to < from)
        {
            return;
        }

        AggregatorTelemetry.SeqLost.Add(to - from + 1, _tags);
        logger.SequenceLost(providerId, from, to);
    }
}
