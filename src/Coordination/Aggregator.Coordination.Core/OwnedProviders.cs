using System.Collections.Concurrent;
using Aggregator.Core;
using Microsoft.Extensions.Logging;

namespace Aggregator.Coordination.Core;

/// <summary>
/// The providers this instance reads, each with the lock that entitles it to read it, and the only code that talks to the ownership
/// handler. Two rules hold by construction: the handler is started only for a lock that is already held, and a lock is released
/// only after the handler has stopped (or has been given up on, see <see cref="StopAsync"/>).
/// The ownership state is mutated by the coordinator loop only (hand-overs of different providers may run in parallel, each touching
/// just its own entry); every other thread only reads <see cref="Ids"/>. Created by <see cref="OwnershipCoordinator"/>.
/// </summary>
public sealed class OwnedProviders
{
    private static readonly TimeSpan LogInterval = TimeSpan.FromSeconds(30);

    /// <summary>How long a handler may take to react once its deadline has passed. After that its stop is given up on.</summary>
    private static readonly TimeSpan OverrunGrace = TimeSpan.FromSeconds(5);

    private readonly IOwnershipHandler _handler;
    private readonly TimeSpan _handoverTimeout;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly LogThrottle _startFailureLog;
    private readonly ConcurrentDictionary<string, IProviderLock> _locks = new(StringComparer.Ordinal);

    /// <summary>Stops given up on after their deadline, by provider: the handler's own task, watched until it ends.</summary>
    private readonly ConcurrentDictionary<string, Task> _abandonedStops = new(StringComparer.Ordinal);

    internal OwnedProviders(IOwnershipHandler handler, TimeSpan handoverTimeout, TimeProvider time, ILogger logger)
    {
        _handler = handler;
        _handoverTimeout = handoverTimeout;
        _time = time;
        _logger = logger;
        _startFailureLog = new LogThrottle(time, LogInterval);
    }

    public IReadOnlyCollection<string> Ids => [.. _locks.Keys];

    public int Count => _locks.Count;

    public bool Contains(string providerId) => _locks.ContainsKey(providerId);

    /// <summary>Owned providers whose lock is gone: it must be re-acquired or the provider given back.</summary>
    public IReadOnlyList<string> FindLost() => [.. _locks.Where(entry => entry.Value.Lost.IsCancellationRequested).Select(entry => entry.Key)];

    /// <summary>
    /// Starts reading a provider whose lock is already held and takes over the lock: it is kept once the provider runs and released
    /// otherwise. A failed start is counted, logged (throttled) and left for the next cycle to retry; only shutdown propagates.
    /// A provider whose abandoned stop is still running is not started: the handler never sees a start overlap a stop.
    /// </summary>
    public async Task StartAsync(string providerId, IProviderLock heldLock, CancellationToken cancellationToken)
    {
        var started = false;
        try
        {
            EnsureNoAbandonedStopRunning(providerId);
            using var deadline = new CancellationTokenSource(_handoverTimeout, _time);
            using var bounded = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
            await _handler.StartAsync(providerId, bounded.Token);
            started = true;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            CoordinationMetrics.StartFailures.Add(1, CoordinationMetrics.Tag(providerId));
            if (_startFailureLog.TryAcquire(providerId))
            {
                _logger.StartFailed(ex, providerId);
            }
        }
        finally
        {
            if (!started)
            {
                await DisposeLockAsync(providerId, heldLock);
            }
        }

        if (started)
        {
            _locks[providerId] = heldLock;
            CoordinationMetrics.Acquired.Add(1, CoordinationMetrics.Tag(providerId));
            _logger.Acquired(providerId);
        }
    }

    /// <summary>Swaps the lock of an owned provider for a freshly acquired one and releases the old (lost) one. Reading is not interrupted.</summary>
    public async Task ReplaceLockAsync(string providerId, IProviderLock fresh)
    {
        var previous = _locks[providerId];
        _locks[providerId] = fresh;
        await DisposeLockAsync(providerId, previous);
    }

    /// <summary>
    /// Hand-over: stop reading gracefully, and only then release the lock, so the next owner never overlaps a reader that is still
    /// running. The handler gets the hand-over timeout as its deadline. A handler that fails, gives up at the deadline, or ignores the
    /// deadline altogether (given up on after a short grace period) cannot keep the provider locked; in that last case the old
    /// reader may overlap the next owner, which is safe because writes are idempotent. Never throws.
    /// </summary>
    public async Task StopAsync(string providerId, ReleaseReason reason)
    {
        if (!_locks.TryGetValue(providerId, out var held))
        {
            return;
        }

        await StopReadingAsync(providerId);
        _locks.TryRemove(providerId, out _);
        await DisposeLockAsync(providerId, held);
        CoordinationMetrics.Released.Add(1, CoordinationMetrics.Tags(providerId, reason));
        _logger.Released(providerId, reason);
    }

    public Task StopAllAsync(ReleaseReason reason) => Task.WhenAll(Ids.Select(providerId => StopAsync(providerId, reason)));

    private async Task StopReadingAsync(string providerId)
    {
        using var deadline = new CancellationTokenSource(_handoverTimeout, _time);
        Task? stopping = null;
        Exception? failure = null;
        try
        {
            stopping = _handler.StopGracefullyAsync(providerId, deadline.Token);
            await stopping.WaitAsync(_handoverTimeout + OverrunGrace, _time);
        }
        catch (Exception ex)
        {
            failure = ex;
        }

        if (stopping is { IsCompleted: false })
        {
            _abandonedStops[providerId] = WatchAbandonedStopAsync(providerId, stopping);
            CoordinationMetrics.HandoverFailures.Add(1, CoordinationMetrics.Tags(providerId, "hung"));
            _logger.HandoverAbandoned(providerId, _handoverTimeout + OverrunGrace);
        }
        else if (deadline.IsCancellationRequested)
        {
            CoordinationMetrics.HandoverFailures.Add(1, CoordinationMetrics.Tags(providerId, "timeout"));
            _logger.HandoverTimedOut(failure, providerId);
        }
        else if (failure is not null)
        {
            CoordinationMetrics.HandoverFailures.Add(1, CoordinationMetrics.Tags(providerId, "error"));
            _logger.HandoverFailed(failure, providerId);
        }
    }

    /// <summary>Keeps the outcome of a stop that was given up on from going unobserved. Never throws.</summary>
    private async Task WatchAbandonedStopAsync(string providerId, Task stopping)
    {
        try
        {
            await stopping;
            _logger.AbandonedStopFinished(providerId);
        }
        catch (Exception ex)
        {
            _logger.AbandonedStopFailed(ex, providerId);
        }
    }

    private void EnsureNoAbandonedStopRunning(string providerId)
    {
        if (!_abandonedStops.TryGetValue(providerId, out var watching))
        {
            return;
        }

        if (!watching.IsCompleted)
        {
            throw new InvalidOperationException($"The abandoned stop of provider '{providerId}' is still running.");
        }

        _abandonedStops.TryRemove(new KeyValuePair<string, Task>(providerId, watching));
    }

    /// <summary>A lock that cannot be released cleanly is counted and logged, never rethrown: the hand-over must go on.</summary>
    private async Task DisposeLockAsync(string providerId, IProviderLock held)
    {
        try
        {
            await held.DisposeAsync();
        }
        catch (Exception ex)
        {
            CoordinationMetrics.ReleaseFailures.Add(1, CoordinationMetrics.Tag(providerId));
            _logger.ReleaseFailed(ex, providerId);
        }
    }
}
