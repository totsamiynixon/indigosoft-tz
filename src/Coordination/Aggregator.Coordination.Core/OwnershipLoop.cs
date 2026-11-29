using Aggregator.Core;
using Microsoft.Extensions.Logging;

namespace Aggregator.Coordination.Core;

/// <summary>
/// Runs a coordination cycle now and then every interval until cancelled. A failing cycle never ends the loop: it is counted, logged
/// (throttled) and retried at the next tick, so a coordination outage leaves the current ownership untouched until it is over.
/// </summary>
internal sealed class OwnershipLoop(TimeSpan interval, TimeProvider time, ILogger logger)
{
    private static readonly TimeSpan LogInterval = TimeSpan.FromSeconds(30);

    private readonly LogThrottle _failureLog = new(time, LogInterval);
    private int _failedCycles;

    /// <summary>Returns normally when <paramref name="cancellationToken"/> is cancelled; the caller hands the providers over after that.</summary>
    public async Task RunAsync(Func<CancellationToken, Task> cycle, CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(interval, time);
        try
        {
            do
            {
                await RunCycleAsync(cycle, cancellationToken);
            }
            while (await timer.WaitForNextTickAsync(cancellationToken));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Shutdown.
        }
    }

    private async Task RunCycleAsync(Func<CancellationToken, Task> cycle, CancellationToken cancellationToken)
    {
        try
        {
            await cycle(cancellationToken);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            _failedCycles++;
            CoordinationMetrics.CycleFailures.Add(1);
            if (_failureLog.TryAcquire())
            {
                logger.CycleFailed(ex, _failedCycles);
            }

            return;
        }

        if (_failedCycles > 0)
        {
            logger.CycleRecovered(_failedCycles);
            _failedCycles = 0;
        }
    }
}
