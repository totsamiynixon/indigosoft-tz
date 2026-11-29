using System.Diagnostics;
using Aggregator.Core;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Integrations.Core;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>
/// The socket side of one provider: connect, receive (rotating the connection when the provider limits its lifetime), and on any end
/// of the connection back off and connect again, for as long as the reader runs. Every failure is classified, counted and logged
/// (throttled); a failure never ends the loop, only cancellation does.
/// </summary>
internal sealed class ReconnectLoop
{
    private const string ClosedLogKey = "closed";
    private const string FailedLogKey = "failed";

    private readonly ProviderOptions _options;
    private readonly ReconnectPolicy _policy;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly LogThrottle _log;
    private readonly ConnectionRotation _rotation;
    private readonly TagList _tags;

    public ReconnectLoop(ProviderOptions options, IProviderProtocol protocol, ReaderServices services, LogThrottle log, ILogger logger, AdmissionCounter admissions)
    {
        _options = options;
        _policy = services.Policy;
        _time = services.Time;
        _logger = logger;
        _log = log;
        _tags = new TagList { { "provider", options.Id } };
        _rotation = new ConnectionRotation(
            options,
            protocol.Capabilities.AllowsOverlappingConnections,
            cancellationToken => ProviderConnection.ConnectAsync(services.Connector, options, protocol, services.Time, logger, admissions, cancellationToken, () => BeforeSubscribe?.Invoke() ?? Task.CompletedTask),
            services.Time,
            logger);
    }

    public Func<Task>? BeforeSubscribe { private get; set; }
    public Func<Task>? Disconnected { private get; set; }

    public bool IsConnected => _rotation.IsConnected;

    /// <summary>Returns only when <paramref name="stop"/> is cancelled.</summary>
    /// <param name="deliver">Receives every parsed item; it may block (backpressure) and is not cancelled by <paramref name="stop"/>.</param>
    public async Task RunAsync(Func<ParsedItem, ValueTask> deliver, CancellationToken stop)
    {
        var attempt = 0;
        while (!stop.IsCancellationRequested)
        {
            SessionEnd? end = null;
            Exception? error = null;
            ConnectionFailure failure;
            using (var activity = AggregatorTelemetry.ActivitySource.StartActivity("provider.connection"))
            {
                activity?.SetTag("provider", _options.Id);
                try
                {
                    end = await _rotation.RunAsync(deliver, stop);
                    if (stop.IsCancellationRequested)
                    {
                        return; // The connection was closed politely because we are stopping, not because the server ended it.
                    }

                    failure = ConnectionFailure.Of(end);
                }
                catch (Exception) when (stop.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    error = ex;
                    failure = ConnectionFailure.Of(ex);
                    activity?.SetStatus(ActivityStatusCode.Error, failure.Reason);
                }
            }

            if (Disconnected is not null) await Disconnected();
            attempt = _policy.AttemptAfterSession(attempt, _rotation.ConnectedFor);
            var decision = _policy.Decide(attempt++, failure.Kind, failure.RetryAfter);
            Observe(failure, decision, end, error);

            try
            {
                await Task.Delay(decision.Delay, _time, stop);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    /// <summary>Counts every ended connection (the reason carries the close code or the failure) and logs it, throttled.</summary>
    private void Observe(ConnectionFailure failure, ReconnectDecision decision, SessionEnd? end, Exception? error)
    {
        var tags = _tags;
        tags.Add("reason", failure.Reason);
        AggregatorTelemetry.Reconnects.Add(1, tags);

        if (error is IdleTimeoutException)
        {
            AggregatorTelemetry.Stalls.Add(1, _tags);
        }

        if (decision.NeedsAttention)
        {
            AggregatorTelemetry.NeedsAttention.Add(1, _tags);
            _logger.NeedsAttention(_options.Id, failure.Reason, error);
            return;
        }

        if (error is not null)
        {
            if (_log.TryAcquire(FailedLogKey))
            {
                _logger.SessionFailed(_options.Id, failure.Reason, error);
            }
        }
        else if (_log.TryAcquire(ClosedLogKey))
        {
            _logger.ServerClosed(_options.Id, end?.CloseStatus is { } status ? (int)status : null, end?.Description);
        }
    }
}
