using System.Collections.Concurrent;
using Aggregator.Coordination.Core;
using Aggregator.Coordination.Postgres;

namespace Aggregator.UnitTests.Coordination.Fakes;

internal sealed class FakeLockFactory(string owner, FakeLockWorld world) : IProviderLockFactory
{
    public Exception? Failure { get; set; }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    public ConcurrentDictionary<string, FakeLock> Held { get; } = new();

    public Task<IProviderLock?> TryAcquireAsync(string providerId, CancellationToken cancellationToken)
    {
        if (Failure is { } failure)
        {
            throw failure;
        }

        var held = new FakeLock(owner, providerId, world);
        if (!world.TryTake(providerId, owner, held))
        {
            return Task.FromResult<IProviderLock?>(null);
        }

        world.Journal.Add($"{owner}:acquire:{providerId}");
        Held[providerId] = held;
        return Task.FromResult<IProviderLock?>(held);
    }
}
