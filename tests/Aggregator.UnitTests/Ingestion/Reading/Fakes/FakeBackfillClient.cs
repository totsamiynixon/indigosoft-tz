using System.Collections.Concurrent;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Integrations.Core;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

/// <summary>REST backfill over an in-memory store of sequences; can be gated and made to fail.</summary>
internal sealed class FakeBackfillClient(string providerId) : IBackfillClient
{
    private readonly SortedDictionary<long, ParsedItem> _store = [];
    private readonly Lock _gate = new();
    private readonly ConcurrentQueue<long> _calls = new();

    public ConcurrentQueue<Exception> Failures { get; } = new();

    /// <summary>When set, a fetch waits until the task completes (simulates a slow REST call).</summary>
    public TaskCompletionSource? Gate { get; set; }

    public long? OldestAvailableSeq { get; set; }

    public IReadOnlyCollection<long> Calls => _calls;

    public FakeBackfillClient Has(long epoch, params long[] sequences)
    {
        lock (_gate)
        {
            foreach (var seq in sequences)
            {
                _store[seq] = ReadKit.Item(providerId, $"bf-{seq}", epoch, seq);
            }
        }

        return this;
    }

    public async Task<BackfillPage> FetchAsync(long fromSeq, int limit, CancellationToken cancellationToken)
    {
        _calls.Enqueue(fromSeq);
        if (Gate is { } gate)
        {
            await gate.Task.WaitAsync(cancellationToken);
        }

        if (Failures.TryDequeue(out var failure))
        {
            throw failure;
        }

        lock (_gate)
        {
            var matching = _store.Where(p => p.Key >= fromSeq).Select(p => p.Value).ToList();
            var page = matching.Take(limit).ToList();
            return new BackfillPage(page, page.FirstOrDefault()?.Epoch, OldestAvailableSeq, HasMore: matching.Count > page.Count);
        }
    }
}
