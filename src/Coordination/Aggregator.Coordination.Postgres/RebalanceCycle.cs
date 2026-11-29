using Aggregator.Coordination.Core;
using Aggregator.Core;
using Microsoft.Extensions.Logging;

namespace Aggregator.Coordination.Postgres;

/// <summary>
/// One fair-share round: resolve locks whose connection was lost, hand the surplus over, take free providers up to the share.
/// Run only by the coordinator loop, which is the sole writer of the ownership state; the lost-lock tokens are polled here and never
/// subscribed to, so a lock loss cannot race with the round. A database failure propagates to the loop and leaves the current ownership
/// untouched (the owned readers keep running: nobody else could take them while the database is down).
/// </summary>
internal sealed class RebalanceCycle(
    IReadOnlyCollection<string> providerIds,
    string instanceId,
    OwnedProviders owned,
    IProviderLockFactory locks,
    IInstanceDirectory directory,
    MembershipStabilizer stabilizer,
    TimeProvider time,
    ILogger logger)
{
    private static readonly TimeSpan LogInterval = TimeSpan.FromSeconds(30);

    private readonly LogThrottle _reestablishedLog = new(time, LogInterval);
    private int _reportedInstances;

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        await ResolveLostLocksAsync(cancellationToken);

        var instances = stabilizer.Observe(await directory.CountLiveInstancesAsync(cancellationToken));
        var target = FairShare.TargetCount(providerIds.Count, instances);
        if (instances != _reportedInstances)
        {
            _reportedInstances = instances;
            logger.ShareChanged(instances, target, providerIds.Count);
        }

        await Task.WhenAll(FairShare.Surplus(instanceId, owned.Ids, target).Select(providerId => owned.StopAsync(providerId, ReleaseReason.Rebalance)));
        await AcquireFreeAsync(target, cancellationToken);
    }

    /// <summary>
    /// A lock whose connection broke is treated as released. If it can be taken again at once nobody else grabbed it and reading
    /// continues untouched; otherwise another instance owns the provider now and it is given back.
    /// </summary>
    private async Task ResolveLostLocksAsync(CancellationToken cancellationToken)
    {
        foreach (var providerId in owned.FindLost())
        {
            var fresh = await locks.TryAcquireAsync(providerId, cancellationToken);
            PostgresCoordinationMetrics.LockLost(providerId);
            if (fresh is null)
            {
                logger.LockTakenOver(providerId);
                await owned.StopAsync(providerId, ReleaseReason.Lost);
            }
            else
            {
                await owned.ReplaceLockAsync(providerId, fresh);
                if (_reestablishedLog.TryAcquire(providerId))
                {
                    logger.LockReestablished(providerId);
                }
            }
        }
    }

    private async Task AcquireFreeAsync(int target, CancellationToken cancellationToken)
    {
        foreach (var providerId in FairShare.ByPreference(instanceId, providerIds))
        {
            if (owned.Count >= target)
            {
                return;
            }

            if (owned.Contains(providerId))
            {
                continue;
            }

            var held = await locks.TryAcquireAsync(providerId, cancellationToken);
            if (held is not null)
            {
                await owned.StartAsync(providerId, held, cancellationToken);
            }
        }
    }
}
