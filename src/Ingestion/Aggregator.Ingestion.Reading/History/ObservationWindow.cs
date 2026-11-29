using Aggregator.Core;
using Aggregator.Ingestion.Core;
using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Contracts.Queries;

namespace Aggregator.Ingestion.Reading.History;

// Owned by the single consumer for this source, across all of its socket sessions.
internal sealed class ObservationWindow(string source, IIngestionQueue queue, AdmissionCounter admissions)
{
    private const int Depth = 50;
    private readonly Dictionary<string, Queue<TradeFields>> _tails = new(StringComparer.Ordinal);

    public TradeFields[] Tail(string pair) => _tails[pair].ToArray();

    public async Task RestoreAsync(IEnumerable<string> pairs, ITickQueries history, CancellationToken cancellationToken)
    {
        foreach (var pair in pairs)
        {
            var tail = await history.ExecuteAsync(new GetObservationTailQuery(source, pair, Depth), cancellationToken);
            _tails[pair] = new Queue<TradeFields>(tail);
        }
    }

    public async ValueTask AcceptAsync(AnonymousTrades frame, CancellationToken cancellationToken, bool live = true)
    {
        var settled = 0;
        try
        {
            var tail = _tails[frame.Pair];
            var overlap = frame.IsSnapshot ? SnapshotOverlap.Length(tail.ToArray(), frame.Trades) : 0;
            if (overlap > 0)
            {
                settled = overlap;
                AggregatorTelemetry.Duplicates.Add(overlap, new KeyValuePair<string, object?>("layer", "snapshot"));
            }

            for (var index = overlap; index < frame.Trades.Count; index++)
            {
                var trade = frame.Trades[index];
                var record = new TickRecord(source, Guid.NewGuid().ToString("N"), frame.Pair, trade.Price, trade.Volume,
                    TimestampConverter.FromUnixSeconds(trade.ExchangeTime).Value, frame.ReceivedAt) { Observation = trade };
                await queue.EnqueueAsync(new IngestItem(source, record, null, null, null), cancellationToken);
                settled++;
                if (tail.Count == Depth)
                {
                    tail.Dequeue();
                }

                tail.Enqueue(trade);
            }
        }
        catch (Exception ex) when (ex is not System.Threading.Channels.ChannelClosedException && !cancellationToken.IsCancellationRequested && ex is not OperationCanceledException)
        {
            // A processing failure discards the rest of this frame. Shutdown instead leaves it pending.
            settled = frame.Trades.Count;
            throw;
        }
        finally
        {
            if (live) admissions.Complete(settled);
        }
    }
}
