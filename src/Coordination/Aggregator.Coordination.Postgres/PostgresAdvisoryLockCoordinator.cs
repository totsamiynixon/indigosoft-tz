using Aggregator.Coordination.Core;
using Microsoft.Extensions.Logging;

namespace Aggregator.Coordination.Postgres;

/// <summary>
/// Fair-share ownership over exclusive per-provider PostgreSQL advisory locks: every cycle (see <see cref="RebalanceCycle"/>) counts the
/// live instances, resolves lost locks, hands surplus providers over (stop first, release the lock after) and takes free ones up to the
/// share (start only after the lock is held). On cancellation every owned provider is handed over before the instance disappears from
/// the live set. Registered by <c>AddPostgresCoordination</c>.
/// </summary>
public sealed class PostgresAdvisoryLockCoordinator : OwnershipCoordinator
{
    private readonly string _instanceId;
    private readonly PostgresCoordinationOptions _options;
    private readonly IProviderLockFactory _locks;
    private readonly IInstanceDirectory _directory;
    private readonly TimeProvider _timeProvider;

    internal PostgresAdvisoryLockCoordinator(
        CoordinationOptions common,
        PostgresCoordinationOptions options,
        IProviderLockFactory locks,
        IInstanceDirectory directory,
        TimeProvider timeProvider,
        ILogger<PostgresAdvisoryLockCoordinator> logger)
        : base(common, options.CycleInterval, timeProvider, logger)
    {
        _instanceId = common.InstanceId;
        _options = options;
        _locks = locks;
        _directory = directory;
        _timeProvider = timeProvider;
    }

    protected override Func<CancellationToken, Task> CreateCycle(IReadOnlyCollection<string> providerIds, OwnedProviders owned) =>
        new RebalanceCycle(
            providerIds,
            _instanceId,
            owned,
            _locks,
            _directory,
            new MembershipStabilizer(_options.StabilizationWindow, _timeProvider),
            _timeProvider,
            Logger).RunAsync;

    /// <summary>The directory goes last: until then the other instances still count this one, so they do not react to a half-finished hand-over.</summary>
    protected override async ValueTask ReleaseResourcesAsync()
    {
        try
        {
            await _locks.DisposeAsync();
        }
        finally
        {
            await _directory.DisposeAsync();
        }
    }
}
