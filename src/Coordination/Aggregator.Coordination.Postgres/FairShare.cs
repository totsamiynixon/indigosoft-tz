namespace Aggregator.Coordination.Postgres;

/// <summary>
/// Pure fair-share arithmetic. Every instance sheds only what exceeds the common share and takes only up to it, so all moves are
/// bounded by the same number and the assignment converges: no provider can be given up and taken back forever. Which providers move
/// is deterministic and needs no communication (rendezvous-style hashing of instance and provider): an instance sheds the providers it
/// ranks last and takes the free ones it ranks first. Contention for one free provider is arbitrated by its lock, not by this class.
/// </summary>
internal static class FairShare
{
    private const ulong FnvOffsetBasis = 14695981039346656037UL;
    private const ulong FnvPrime = 1099511628211UL;

    /// <summary>ceil(providers / instances): the shares of all instances together always cover every provider.</summary>
    public static int TargetCount(int providerCount, int instanceCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(providerCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(instanceCount);
        return (providerCount + instanceCount - 1) / instanceCount;
    }

    /// <summary>Providers ordered from most to least wanted by this instance; equal ranks fall back to the ordinal id order.</summary>
    public static IReadOnlyList<string> ByPreference(string instanceId, IEnumerable<string> providers) =>
        [.. providers.OrderBy(provider => Rank(instanceId, provider)).ThenBy(provider => provider, StringComparer.Ordinal)];

    /// <summary>The owned providers to hand over so that no more than <paramref name="target"/> remain: the least wanted ones.</summary>
    public static IReadOnlyList<string> Surplus(string instanceId, IEnumerable<string> owned, int target) =>
        [.. ByPreference(instanceId, owned).Skip(target)];

    /// <summary>Rendezvous weight of a provider for an instance. FNV-1a (stable across processes, unlike string.GetHashCode) plus a final avalanche.</summary>
    internal static ulong Rank(string instanceId, string providerId)
    {
        var hash = Append(FnvOffsetBasis, instanceId);
        hash = Append(hash, "\0"); // separator, so ("ab", "c") differs from ("a", "bc")
        hash = Append(hash, providerId);

        hash ^= hash >> 33;
        hash *= 0xFF51AFD7ED558CCDUL;
        hash ^= hash >> 33;
        hash *= 0xC4CEB9FE1A85EC53UL;
        hash ^= hash >> 33;
        return hash;
    }

    private static ulong Append(ulong hash, string text)
    {
        foreach (var c in text)
        {
            hash = (hash ^ c) * FnvPrime;
        }

        return hash;
    }
}
