using Aggregator.Coordination.Core;

namespace Aggregator.UnitTests.Coordination.Fakes;

internal sealed class FakeLock(string owner, string providerId, FakeLockWorld world) : IProviderLock
{
    private readonly CancellationTokenSource _lost = new();

    public CancellationToken Lost => _lost.Token;

    /// <summary>The connection broke: the server dropped the lock and the client noticed.</summary>
    public void Break()
    {
        world.Release(providerId, this);
        _lost.Cancel();
    }

    public ValueTask DisposeAsync()
    {
        world.Release(providerId, this);
        world.Journal.Add($"{owner}:release:{providerId}");
        return ValueTask.CompletedTask;
    }
}
