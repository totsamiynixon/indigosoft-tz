using System.Diagnostics;
using System.Threading.Channels;
using Aggregator.Core;
using Aggregator.Ingestion.Reading.Connections;
using Aggregator.Ingestion.Reading.History;
using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Reading;

/// <summary>
/// Reads one provider: a socket side (<see cref="ReconnectLoop"/>) feeds a bounded live buffer, a processing side
/// (<see cref="ItemProcessor"/>: sequence, gap fill, enqueue) drains it. While a gap is being filled the live frames wait in
/// the buffer; when it is full the socket pauses. Providers are isolated: each has its own reader and shares only the queue.
/// <para>
/// Stopping is two-step. <c>stop</c> ends reading: what was received is still processed and enqueued. <c>abort</c> (the hand-over
/// deadline) abandons whatever still waits for room in the queue; those items are re-read from the checkpoint at the next start
/// (providers with a sequence) or counted as abandoned.
/// </para>
/// </summary>
internal sealed class ProviderReader : IProviderReader
{
    private const string ItemFailedLogKey = "item-failed";
    private static readonly TimeSpan LogInterval = TimeSpan.FromSeconds(10);

    private readonly ProviderOptions _options;
    private readonly IProviderProtocol _protocol;
    private readonly IHistoryIntegration? _history;
    private readonly IBackfillClient? _backfill;
    private readonly ReaderServices _services;
    private readonly ILogger _logger;
    private readonly LogThrottle _log;
    private readonly AdmissionCounter _admissions;
    private readonly ReconnectLoop _reconnects;
    private readonly TagList _tags;

    public ProviderReader(ProviderOptions options, IProviderProtocol protocol, IBackfillClient? backfill, ReaderServices services, ILogger logger, IHistoryIntegration? history = null)
    {
        _history = history;
        _options = options;
        _protocol = protocol;
        _backfill = backfill;
        _services = services;
        _logger = logger;
        _log = new LogThrottle(services.Time, LogInterval);
        _admissions = new AdmissionCounter(options.Id, logger);
        _reconnects = new ReconnectLoop(options, protocol, services, _log, logger, _admissions);
        _tags = new TagList { { "provider", options.Id } };
    }

    public bool IsConnected => _reconnects.IsConnected;

    public async Task RunAsync(CancellationToken stop, CancellationToken abort)
    {
        using var receiving = CancellationTokenSource.CreateLinkedTokenSource(stop, abort);
        try
        {
            var (processor, window) = await CreateProcessorAsync(receiving.Token);
            if (_history is null)
            {
                await RunPipelineAsync(processor, receiving, abort);
                return;
            }

            if (window is null)
            {
                await _services.Recovery.WaitUntilDrainedAsync(receiving.Token);
            }
            var stream = new HistoryLiveStream(_reconnects, _services.Reading.BackfillLiveBufferCapacity, receiving.Token, abort);
            var context = new HistoryContext(_services.Ticks, _services.Time, _services.Reading.HistoryFallbackDelay,
                _services.Reading.HistoryPollInterval, attempt => _services.Policy.Decide(attempt, FailureKind.Transient).Delay,
                (item, ct) => processor.ProcessAsync(item, ct, ct), processor.ProcessRecoveredAsync,
                window is null ? null : window.Tail);
            await _history.RunHistoryAsync(_options, context, stream.SubscribeAsync, receiving.Token, abort);
        }
        catch (OperationCanceledException) when (receiving.IsCancellationRequested)
        {
            // Stop and hand-over deadlines cancel both transport and history work.
        }
        finally { _admissions.Finish(); }
    }

    private async Task<(ItemProcessor, ObservationWindow?)> CreateProcessorAsync(CancellationToken cancellationToken)
    {
        var tracker = _protocol.Capabilities.HasSequence && _history is null
            ? new SequenceTracker(await LoadCheckpointAsync(cancellationToken))
            : null;
        var gapFiller = new GapFiller(_options.Id, _backfill, _services.Policy, _log, _services.Time, _logger);
        ObservationWindow? window = null;
        if (_protocol.Capabilities.HasAnonymousTrades)
        {
            window = new ObservationWindow(_options.Id, _services.Queue, _admissions);
            await _services.Recovery.WaitUntilDrainedAsync(cancellationToken);
            for (var attempt = 0; ; attempt++)
            {
                try
                {
                    await window.RestoreAsync(_options.Instruments, _services.Ticks, cancellationToken);
                    break;
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                {
                    _logger.CheckpointLoadFailed(_options.Id, ex);
                    await Task.Delay(_services.Policy.Decide(attempt, FailureKind.Transient).Delay, _services.Time, cancellationToken);
                }
            }
        }

        return (new ItemProcessor(_options.Id, tracker, gapFiller, window, _services.Queue, _log, _logger, _admissions), window);
    }

    /// <summary>
    /// The stored position to resume from. Nothing is read from the provider before this succeeds: while the database is
    /// unavailable it is retried with backoff.
    /// </summary>
    private async Task<SequenceCheckpoint?> LoadCheckpointAsync(CancellationToken cancellationToken)
    {
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                var checkpoints = await _services.Ticks.ExecuteAsync(new GetCheckpointsQuery(), cancellationToken);
                if (!checkpoints.TryGetValue(_options.Id, out var checkpoint))
                {
                    return null;
                }

                _logger.Resuming(_options.Id, checkpoint.Epoch, checkpoint.Seq);
                return checkpoint;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                _logger.CheckpointLoadFailed(_options.Id, ex);
                await Task.Delay(_services.Policy.Decide(attempt, FailureKind.Transient).Delay, _services.Time, cancellationToken);
            }
        }
    }

    private async Task RunPipelineAsync(ItemProcessor processor, CancellationTokenSource receiving, CancellationToken abort)
    {
        var live = Channel.CreateBounded<ParsedItem>(new BoundedChannelOptions(_services.Reading.BackfillLiveBufferCapacity)
        {
            SingleReader = true,
            SingleWriter = false, // Two connections write while one is being replaced.
            FullMode = BoundedChannelFullMode.Wait,
        });

        var consumer = ConsumeAsync(live, processor, receiving, abort);
        try
        {
            await _reconnects.RunAsync(item => live.Writer.WriteAsync(item, abort), receiving.Token);
        }
        finally
        {
            live.Writer.TryComplete();
            await consumer;
        }
    }

    /// <summary>
    /// Processes the live buffer until it is complete and empty. When the consumer ends early (stop during a gap fill, deadline, closed
    /// queue) it stops the socket side too and closes the buffer, so a writer blocked on a full buffer is released at once.
    /// </summary>
    private async Task ConsumeAsync(Channel<ParsedItem> live, ItemProcessor processor, CancellationTokenSource receiving, CancellationToken abort)
    {
        try
        {
            await foreach (var item in live.Reader.ReadAllAsync(abort))
            {
                await ProcessItemAsync(processor, item, receiving, abort);
            }
        }
        catch (OperationCanceledException) when (receiving.IsCancellationRequested)
        {
        }
        catch (ChannelClosedException)
        {
            _logger.QueueClosed(_options.Id);
        }
        finally
        {
            await receiving.CancelAsync();
            live.Writer.TryComplete();
        }
    }

    /// <summary>
    /// One item that cannot be processed is dropped, counted and logged (throttled) and the stream goes on. Cancellation by the reader's
    /// own tokens and a closed queue end the consumer instead; a cancellation from anywhere else is a bug like any other failure.
    /// </summary>
    private async Task ProcessItemAsync(ItemProcessor processor, ParsedItem item, CancellationTokenSource receiving, CancellationToken abort)
    {
        try
        {
            await processor.ProcessAsync(item, receiving.Token, abort);
        }
        catch (Exception ex) when (ex is not ChannelClosedException && !(ex is OperationCanceledException && receiving.IsCancellationRequested))
        {
            if (item.Anonymous is null) _admissions.Complete();
            ReaderMetrics.ItemFailures.Add(1, _tags);
            if (_log.TryAcquire(ItemFailedLogKey))
            {
                _logger.ItemFailed(_options.Id, ex);
            }
        }
    }
}
