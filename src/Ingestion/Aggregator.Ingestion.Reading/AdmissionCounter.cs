using Aggregator.Core;
using Aggregator.Integrations.Core.Messages;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Reading;

// Owned by one reader, shared by its sockets and recovery workers. Count decoded trades before
// a bounded write can block, then release each trade only after enqueue or snapshot reconciliation.
internal sealed class AdmissionCounter(string provider, ILogger logger)
{
    private readonly KeyValuePair<string, object?> _tag = new("provider", provider);
    private long _pending;

    public void Receive(ParsedItem item, bool live = true)
    {
        var trades = item.Anonymous?.Trades.Count ?? (item.Record is null ? 0 : 1);
        if (live) Interlocked.Add(ref _pending, item.Anonymous?.Trades.Count ?? 1);
        if (trades > 0) AggregatorTelemetry.Received.Add(trades, _tag);
    }

    public void Complete(int count = 1) => Interlocked.Add(ref _pending, -count);

    public void Finish()
    {
        var pending = Interlocked.Exchange(ref _pending, 0);
        if (pending <= 0) return;
        ReaderMetrics.Abandoned.Add(pending, _tag);
        logger.ProcessingAborted(provider, pending);
    }
}
