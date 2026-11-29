namespace Aggregator.Coordination.Core;

/// <summary>Why this instance stopped owning a provider (the <c>reason</c> tag of the released-providers metric).</summary>
public enum ReleaseReason
{
    /// <summary>Above the fair share: handed over so another instance can take it.</summary>
    Rebalance,

    /// <summary>The lock was lost and somebody else holds it now.</summary>
    Lost,

    /// <summary>The coordinator is shutting down.</summary>
    Shutdown,
}
