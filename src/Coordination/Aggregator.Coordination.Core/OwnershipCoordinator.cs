using Microsoft.Extensions.Logging;

namespace Aggregator.Coordination.Core;

/// <summary>
/// The skeleton every coordinator shares, so the delicate parts exist exactly once: the run-once guard, the failure-tolerant cycle loop,
/// and the shutdown order (hand every provider over first, only then let go of what the coordinator itself holds, so the instance
/// stays visible to the others until it is done). An implementation decides, once per cycle, which providers to take and which to
/// give up, through <see cref="OwnedProviders"/>.
/// </summary>
public abstract class OwnershipCoordinator : IOwnershipCoordinator
{
    private readonly CoordinationOptions _options;
    private readonly TimeSpan _cycleInterval;
    private readonly TimeProvider _timeProvider;
    private int _started;
    private volatile OwnedProviders? _owned;

    protected OwnershipCoordinator(CoordinationOptions options, TimeSpan cycleInterval, TimeProvider timeProvider, ILogger logger)
    {
        _options = options;
        _cycleInterval = cycleInterval;
        _timeProvider = timeProvider;
        Logger = logger;
        CoordinationMetrics.RegisterOwnedGauge(options.InstanceId, () => _owned?.Count ?? 0);
    }

    public IReadOnlyCollection<string> Owned => _owned?.Ids ?? [];

    protected ILogger Logger { get; }

    public async Task RunAsync(IReadOnlyCollection<string> providerIds, IOwnershipHandler handler, CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref _started, 1) == 1)
        {
            throw new InvalidOperationException("The coordinator runs once per instance.");
        }

        var distinctIds = providerIds.Distinct(StringComparer.Ordinal).ToArray();
        var owned = new OwnedProviders(handler, _options.HandoverTimeout, _timeProvider, Logger);
        _owned = owned;

        Logger.Started(_options.InstanceId, distinctIds.Length);
        try
        {
            await new OwnershipLoop(_cycleInterval, _timeProvider, Logger).RunAsync(CreateCycle(distinctIds, owned), cancellationToken);
        }
        finally
        {
            // The loop is over, so no cycle can overlap this hand-over.
            try
            {
                await owned.StopAllAsync(ReleaseReason.Shutdown);
            }
            finally
            {
                await ReleaseOwnResourcesAsync();
                Logger.Stopped();
            }
        }
    }

    private async Task ReleaseOwnResourcesAsync()
    {
        try
        {
            await ReleaseResourcesAsync();
        }
        catch (Exception ex)
        {
            // The providers are handed over already and the process is stopping: there is nothing left to do but report it.
            Logger.ResourcesNotReleased(ex);
        }
    }

    /// <summary>
    /// Creates the cycle of one run: one round of coordination, run now and then every cycle interval, and the only code that starts
    /// or stops providers while the coordinator runs. A cycle that throws is counted and retried at the next tick; the current
    /// ownership is left untouched. Cancelled at shutdown.
    /// </summary>
    protected abstract Func<CancellationToken, Task> CreateCycle(IReadOnlyCollection<string> providerIds, OwnedProviders owned);

    /// <summary>
    /// Lets go of what the coordinator holds (connections and the like), after every provider has been handed over.
    /// Runs even when the hand-over failed; an exception is logged, not rethrown.
    /// </summary>
    protected virtual ValueTask ReleaseResourcesAsync() => ValueTask.CompletedTask;
}
