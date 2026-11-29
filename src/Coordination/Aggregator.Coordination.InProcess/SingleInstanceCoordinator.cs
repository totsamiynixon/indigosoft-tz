using Aggregator.Coordination.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aggregator.Coordination.InProcess;

/// <summary>
/// Mode <c>Single</c>: this instance owns every provider until it is cancelled, then hands them all over.
/// A provider that failed to start is retried every cycle, so one broken provider neither stops the others nor needs a restart.
/// </summary>
public sealed class SingleInstanceCoordinator(IOptions<CoordinationOptions> options, TimeProvider timeProvider, ILogger<SingleInstanceCoordinator> logger)
    : OwnershipCoordinator(options.Value, RetryInterval, timeProvider, logger)
{
    private static readonly TimeSpan RetryInterval = TimeSpan.FromSeconds(5);

    protected override Func<CancellationToken, Task> CreateCycle(IReadOnlyCollection<string> providerIds, OwnedProviders owned) =>
        cancellationToken => StartMissingAsync(providerIds, owned, cancellationToken);

    private static async Task StartMissingAsync(IReadOnlyCollection<string> providerIds, OwnedProviders owned, CancellationToken cancellationToken)
    {
        foreach (var providerId in providerIds.Where(providerId => !owned.Contains(providerId)))
        {
            await owned.StartAsync(providerId, InProcessProviderLock.Instance, cancellationToken);
        }
    }
}
