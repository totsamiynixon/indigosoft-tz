using System.Collections.Concurrent;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

internal sealed class FakeTickQueries : ITickQueries
{
    private readonly Lock _gate = new();
    private int _queries;

    public Dictionary<string, SequenceCheckpoint> Checkpoints { get; } = [];

    public ConcurrentQueue<Exception> Failures { get; } = new();

    public IReadOnlyList<TradeFields> ObservationTail { get; set; } = [];

    public int Queries => Volatile.Read(ref _queries);

    public Task<TResult> ExecuteAsync<TResult>(TickQuery<TResult> query, CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _queries);
        if (Failures.TryDequeue(out var failure))
        {
            throw failure;
        }

        lock (_gate)
        {
            if (query is GetObservationTailQuery) return Task.FromResult((TResult)ObservationTail);
            IReadOnlyDictionary<string, SequenceCheckpoint> copy = new Dictionary<string, SequenceCheckpoint>(Checkpoints);
            return Task.FromResult((TResult)copy);
        }
    }
}
