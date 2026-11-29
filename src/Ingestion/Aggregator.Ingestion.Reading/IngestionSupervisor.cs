using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Aggregator.Coordination.Core;
using Aggregator.Core;
using Aggregator.Integrations.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Reading;

/// <summary>
/// Starts and stops the reader of each provider on the coordinator's request. Every reader runs as an owned task that is awaited
/// when it stops, so nothing is fire-and-forget. Start and stop are idempotent and serialised per provider.
/// </summary>
internal sealed class IngestionSupervisor : IOwnershipHandler
{
    private readonly IReadOnlyDictionary<string, ProviderOptions> _providers;
    private readonly IProviderReaderFactory _factory;
    private readonly ILogger<IngestionSupervisor> _logger;
    private readonly ConcurrentDictionary<string, ProviderSlot> _slots = new(StringComparer.Ordinal);

    public IngestionSupervisor(IOptions<ProvidersOptions> providers, IProviderReaderFactory factory, ILogger<IngestionSupervisor> logger)
    {
        _providers = providers.Value.ToDictionary(p => p.Id, StringComparer.Ordinal);
        _factory = factory;
        _logger = logger;
        AggregatorTelemetry.Meter.CreateObservableGauge(
            "provider.connected", ObserveConnections, description: "1 while the connection to an owned provider is established, 0 while it is down");
    }

    /// <exception cref="ArgumentException">The provider is not configured.</exception>
    public async Task StartAsync(string providerId, CancellationToken cancellationToken)
    {
        if (!_providers.TryGetValue(providerId, out var options))
        {
            throw new ArgumentException($"Provider '{providerId}' is not configured.", nameof(providerId));
        }

        var slot = _slots.GetOrAdd(providerId, static _ => new ProviderSlot());
        await slot.Gate.WaitAsync(cancellationToken);
        try
        {
            if (slot.Running is not null)
            {
                return;
            }

            var reader = _factory.Create(options);
            var stop = new CancellationTokenSource();
            var abort = new CancellationTokenSource();
            var running = new RunningReader(reader, stop, abort);
            slot.Running = running;
            running.Completion = RunReaderAsync(options, running);
            _logger.ReaderStarted(providerId);
        }
        finally
        {
            slot.Gate.Release();
        }
    }

    /// <summary>
    /// Stops reading and waits until the reader has finished the items it already holds. When <paramref name="cancellationToken"/>
    /// fires first (the hand-over deadline) the items still waiting for room in the queue are abandoned. After this returns nothing
    /// more is enqueued for the provider.
    /// </summary>
    public async Task StopGracefullyAsync(string providerId, CancellationToken cancellationToken)
    {
        if (!_slots.TryGetValue(providerId, out var slot))
        {
            return;
        }

        await slot.Gate.WaitAsync(CancellationToken.None);
        try
        {
            if (slot.Running is not { } running)
            {
                return;
            }

            await running.Stop.CancelAsync();
            await using (cancellationToken.Register(static state => ((CancellationTokenSource)state!).Cancel(), running.Abort))
            {
                await running.Completion;
            }

            running.Stop.Dispose();
            running.Abort.Dispose();
            slot.Running = null;
            _logger.ReaderStopped(providerId);
        }
        finally
        {
            slot.Gate.Release();
        }
    }

    /// <summary>
    /// Stops every reader that is still running, with the deadline already passed: for the case that the coordinator ended without
    /// handing its providers back. Items not enqueued yet are abandoned and re-read from the checkpoint at the next start.
    /// </summary>
    public Task StopAllAsync() =>
        Task.WhenAll(_slots.Keys.Select(providerId => StopGracefullyAsync(providerId, new CancellationToken(canceled: true))));

    /// <summary>Runs the reader on its own task and observes any exception, so a crashing reader is logged instead of lost.</summary>
    private async Task RunReaderAsync(ProviderOptions options, RunningReader running)
    {
        var stop = running.Stop.Token;
        var retry = false;
        while (!stop.IsCancellationRequested)
        {
            try
            {
                if (retry)
                {
                    await Task.Delay(TimeSpan.FromSeconds(1), stop);
                    running.Current = _factory.Create(options);
                }
                await Task.Run(() => running.Current.RunAsync(stop, running.Abort.Token), CancellationToken.None);
                return;
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested) { return; }
            catch (Exception ex)
            {
                _logger.ReaderCrashed(options.Id, ex);
                retry = true;
            }
        }
    }

    private IEnumerable<Measurement<int>> ObserveConnections()
    {
        foreach (var (providerId, slot) in _slots)
        {
            if (slot.Running is { } running)
            {
                yield return new Measurement<int>(running.Current.IsConnected ? 1 : 0, new KeyValuePair<string, object?>("provider", providerId));
            }
        }
    }
}
