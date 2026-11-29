using Microsoft.Extensions.Options;

namespace Simulator.Streaming;

/// <summary>
/// Drives the hub: one generator loop per process, whatever the number of clients. It also tells the hub when the host starts
/// stopping: Kestrel waits for upgraded connections on shutdown, so the clients must be asked to leave before that wait begins.
/// </summary>
internal sealed class GeneratorService(
    StreamHub hub,
    IHostApplicationLifetime lifetime,
    IOptions<SimulatorOptions> options,
    TimeProvider time,
    ILogger<GeneratorService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var settings = options.Value;
        logger.Started(settings.Provider.ResolvedId, settings.Provider.TypeName, settings.Rate, settings.Retention);

        using var stopping = lifetime.ApplicationStopping.Register(hub.Shutdown);
        using var timer = new PeriodicTimer(settings.GenerationTick, time);
        var retryDelay = TimeSpan.FromMilliseconds(100);
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            try
            {
                hub.Tick();
                retryDelay = TimeSpan.FromMilliseconds(100);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                logger.ReservationFailed(settings.Provider.ResolvedId, retryDelay, ex);
                await Task.Delay(retryDelay, time, stoppingToken);
                retryDelay = TimeSpan.FromMilliseconds(Math.Min(5000, retryDelay.TotalMilliseconds * 2));
            }
        }
    }
}
