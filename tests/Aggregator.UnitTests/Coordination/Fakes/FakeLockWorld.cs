using System.Collections.Concurrent;

namespace Aggregator.UnitTests.Coordination.Fakes;

/// <summary>Stands for the database: which owner holds which provider lock. Shared by several fake coordinators.</summary>
internal sealed class FakeLockWorld
{
    private readonly ConcurrentDictionary<string, Holder> _holders = new();

    public Journal Journal { get; } = new();

    public string? HolderOf(string providerId) => _holders.GetValueOrDefault(providerId)?.Owner;

    public IReadOnlyCollection<string> HeldBy(string owner) => [.. _holders.Where(h => h.Value.Owner == owner).Select(h => h.Key)];

    public bool TryTake(string providerId, string owner, object? token = null) =>
        _holders.TryAdd(providerId, new Holder(owner, token ?? new object()));

    /// <summary>Releases only the lock identified by the token, like a connection that releases only its own lock.</summary>
    public void Release(string providerId, object token)
    {
        if (_holders.TryGetValue(providerId, out var holder) && ReferenceEquals(holder.Token, token))
        {
            _holders.TryRemove(new KeyValuePair<string, Holder>(providerId, holder));
        }
    }

    /// <summary>Somebody else grabs a lock, as after this owner connection was dropped.</summary>
    public void StealFrom(string providerId, string thief) => _holders[providerId] = new Holder(thief, new object());
}
