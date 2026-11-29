using Aggregator.Core;
using Aggregator.Ingestion.Writing.Persistence;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Writing;

internal sealed class StagedDeliveryWorker(
    IDeferredBatchQueue<TickBatch> queue, FinishTickBatch finish, IOptions<WritingOptions> options,
    TimeProvider time, ILogger<StagedDeliveryWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var retry = options.Value.WriteRetryBaseDelay;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var batch = await queue.PeekAsync(stoppingToken);
                if (batch is null)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(100), time, stoppingToken);
                    continue;
                }

                using var attempt = new CancellationTokenSource(options.Value.WriteAttemptTimeout, time);
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, attempt.Token);
                var outcome = await finish(batch.Batch.CommandId, linked.Token);
                // The delivery file also contains rejections discovered while validating its records.
                var inputCount = outcome.Inserted + outcome.Duplicates + outcome.Quarantined;
                CommitReporter.Report(batch.Batch, outcome, inputCount);
                retry = options.Value.WriteRetryBaseDelay;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { return; }
            catch (Exception ex)
            {
                AggregatorTelemetry.WriteRetries.Add(1);
                logger.LogWarning(ex, "Staged delivery is pending on disk; retrying in {Delay}", retry);
                await Task.Delay(retry, time, stoppingToken);
                retry = TimeSpan.FromMilliseconds(Math.Min(options.Value.WriteRetryMaxDelay.TotalMilliseconds, retry.TotalMilliseconds * 2));
            }
        }
    }
}
