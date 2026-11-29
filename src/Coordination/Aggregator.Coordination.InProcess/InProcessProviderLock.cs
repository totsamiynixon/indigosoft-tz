using Aggregator.Coordination.Core;

namespace Aggregator.Coordination.InProcess;

/// <summary>Nobody else can claim a provider in single-instance mode, so its "lock" is never contested and never lost.</summary>
internal sealed class InProcessProviderLock : IProviderLock
{
    public static readonly InProcessProviderLock Instance = new();

    public CancellationToken Lost => CancellationToken.None;

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
