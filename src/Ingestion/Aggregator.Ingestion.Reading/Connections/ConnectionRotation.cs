using Aggregator.Core;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Integrations.Core;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>
/// Runs the connection of one provider and, when the provider limits connection lifetime, replaces it make-before-break
/// at 90% of the lifetime: the second connection is opened and subscribed first, the first one is closed only after the second
/// delivered data. Records seen on both are deduplicated by the writer, so nothing is lost or doubled.
/// Reusable: one instance serves every reconnect of a reader, one <see cref="RunAsync"/> per link.
/// </summary>
internal sealed class ConnectionRotation(
    ProviderOptions options,
    bool allowsOverlappingConnections,
    Func<CancellationToken, Task<ProviderConnection>> connect,
    TimeProvider time,
    ILogger logger)
{
    private const double RotateAtFraction = 0.9;

    private readonly Lock _gate = new();
    private long? _connectedAt;
    private long? _disconnectedAt;

    public bool IsConnected
    {
        get
        {
            lock (_gate)
            {
                return _connectedAt is not null && _disconnectedAt is null;
            }
        }
    }

    /// <summary>
    /// How long the last link stayed up, counted from its first connection (a rotation does not restart the count);
    /// null if no connection was established.
    /// </summary>
    public TimeSpan? ConnectedFor
    {
        get
        {
            lock (_gate)
            {
                return _connectedAt is { } at ? time.GetElapsedTime(at, _disconnectedAt ?? time.GetTimestamp()) : null;
            }
        }
    }

    /// <summary>
    /// Returns when the connection was closed (by the server, or politely by us once <paramref name="stop"/> fired); throws when it
    /// failed. A stop may also surface as <see cref="OperationCanceledException"/>. Whichever way it ends, every connection it opened
    /// is closed and its task finished: nothing is delivered after this returns.
    /// </summary>
    public async Task<SessionEnd> RunAsync(Func<ParsedItem, ValueTask> deliver, CancellationToken stop)
    {
        lock (_gate)
        {
            _connectedAt = null;
            _disconnectedAt = null;
        }

        var primary = await OpenAsync(deliver, stop);
        lock (_gate)
        {
            _connectedAt = primary.OpenedAt;
        }

        try
        {
            while (allowsOverlappingConnections && options.MaxConnectionLifetime is { } lifetime && await IsRotationDueAsync(primary, lifetime, stop))
            {
                var successor = await TryOpenSuccessorAsync(deliver, stop);
                if (successor is null)
                {
                    break; // Keep the old connection; the provider will close it at the end of its lifetime.
                }

                var retired = primary;
                primary = successor;
                if (await RetireAsync(retired) is { } error)
                {
                    logger.RetiredConnectionFailed(options.Id, error);
                }

                AggregatorTelemetry.Rotations.Add(1, new KeyValuePair<string, object?>("provider", options.Id));
                logger.Rotated(options.Id);
            }

            return await primary.Run;
        }
        finally
        {
            lock (_gate)
            {
                _disconnectedAt = time.GetTimestamp();
            }

            // Stops the session if it still runs; if it already ended its outcome has reached the caller (or no longer matters).
            await RetireAsync(primary);
        }
    }

    /// <summary>True when the rotation point (90% of the lifetime, counted from the connection's own start) came first; false when the session ended first.</summary>
    private async Task<bool> IsRotationDueAsync(ProviderSession primary, TimeSpan lifetime, CancellationToken stop)
    {
        var remaining = lifetime * RotateAtFraction - time.GetElapsedTime(primary.OpenedAt);
        using var wait = CancellationTokenSource.CreateLinkedTokenSource(stop);
        var due = Task.Delay(remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero, time, wait.Token);
        var first = await Task.WhenAny(primary.Run, due);
        await wait.CancelAsync();
        stop.ThrowIfCancellationRequested();
        return first == due;
    }

    /// <summary>Opens the second connection; returns it once data flows, or null when it failed or stayed silent (keep the old one).</summary>
    private async Task<ProviderSession?> TryOpenSuccessorAsync(Func<ParsedItem, ValueTask> deliver, CancellationToken stop)
    {
        ProviderSession candidate;
        try
        {
            candidate = await OpenAsync(deliver, stop);
        }
        catch (Exception ex) when (!stop.IsCancellationRequested)
        {
            CountFailure();
            logger.RotationFailed(options.Id, ex);
            return null;
        }

        using var handover = CancellationTokenSource.CreateLinkedTokenSource(stop);
        var silent = Task.Delay(options.IdleTimeout, time, handover.Token);
        var first = await Task.WhenAny(candidate.Connection.FirstDataReceived, candidate.Run, silent);
        await handover.CancelAsync();
        if (stop.IsCancellationRequested)
        {
            await RetireAsync(candidate);
            stop.ThrowIfCancellationRequested();
        }

        if (first == candidate.Connection.FirstDataReceived)
        {
            return candidate;
        }

        CountFailure();
        var ended = candidate.Run.IsCompleted;
        logger.RotationAbandoned(options.Id, ended, await RetireAsync(candidate));
        return null;
    }

    private void CountFailure() =>
        ReaderMetrics.RotationFailures.Add(1, new KeyValuePair<string, object?>("provider", options.Id));

    private async Task<ProviderSession> OpenAsync(Func<ParsedItem, ValueTask> deliver, CancellationToken stop)
    {
        var connection = await connect(stop);
        var cts = CancellationTokenSource.CreateLinkedTokenSource(stop);
        return new ProviderSession(connection, cts, RunOwnedAsync(connection, deliver, cts.Token), time.GetTimestamp());
    }

    /// <summary>Runs the connection and always disposes it, so a closed or failed session never leaks its socket.</summary>
    private static async Task<SessionEnd> RunOwnedAsync(ProviderConnection connection, Func<ParsedItem, ValueTask> deliver, CancellationToken cancellationToken)
    {
        try
        {
            return await connection.RunAsync(deliver, cancellationToken);
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    /// <summary>
    /// Stops a session, waits for it and releases it. Returns the error it ended with (null: cleanly or by our cancellation), so
    /// the outcome of every session is observed and the caller decides whether it is worth a log line.
    /// </summary>
    private static async Task<Exception?> RetireAsync(ProviderSession session)
    {
        await session.Cts.CancelAsync();
        try
        {
            await session.Run;
            return null;
        }
        catch (OperationCanceledException)
        {
            return null; // Cancelled by us just now.
        }
        catch (Exception ex)
        {
            return ex;
        }
        finally
        {
            session.Cts.Dispose();
        }
    }
}
