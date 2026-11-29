using Aggregator.Coordination.Core;
using Aggregator.Ingestion.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Reading;

/// <summary>
/// Hosts provider reading: reads the (validated) provider configuration, waits for the readiness gates, hands the enabled providers to
/// the ownership coordinator and, once the coordinator has given every provider back on shutdown, completes the ingestion queue so
/// the writer drains it and finishes.
/// </summary>
internal sealed class IngestionHostedService(
    IOptions<ProvidersOptions> providers,
    IEnumerable<IReadinessGate> readiness,
    IOwnershipCoordinator coordinator,
    IngestionSupervisor supervisor,
    IIngestionQueue queue,
    ILogger<IngestionHostedService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            // Reading the options validates them (once, if the host did not already do so at start): a bad configuration ends here.
            var enabled = providers.Value.Where(p => p.Enabled).Select(p => p.Id).ToArray();
            logger.ReadingProviders(enabled.Length, providers.Value.Count - enabled.Length);
            if (enabled.Length == 0)
            {
                logger.NoEnabledProvider();
            }

            foreach (var gate in readiness)
            {
                await gate.WaitUntilReadyAsync(stoppingToken);
            }

            await coordinator.RunAsync(enabled, supervisor, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal shutdown.
        }
        finally
        {
            // The coordinator hands every provider back on shutdown. Whatever it did not (it failed) is stopped here: after Complete()
            // no reader may still be enqueueing.
            await supervisor.StopAllAsync();
            queue.Complete();
        }
    }
}
