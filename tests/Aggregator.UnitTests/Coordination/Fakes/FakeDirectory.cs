using Aggregator.Coordination.Postgres;

namespace Aggregator.UnitTests.Coordination.Fakes;

internal sealed class FakeDirectory : IInstanceDirectory
{
    private int _polls;
    public int Polls => Volatile.Read(ref _polls);
    public int Count { get; set; } = 1;

    public Exception? Failure { get; set; }

    public bool Disposed { get; private set; }

    public Task<int> CountLiveInstancesAsync(CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _polls);
        return Failure is { } failure ? throw failure : Task.FromResult(Count);
    }

    public ValueTask DisposeAsync()
    {
        Disposed = true;
        return ValueTask.CompletedTask;
    }
}
