using System.Buffers;
using System.Net.WebSockets;
using System.Text;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>
/// One WebSocket session of one provider: subscribe, then receive. Reassembles frames into messages (bounded by MaxMessageBytes),
/// answers application pings, detects a hung socket with an idle timer driven by <see cref="TimeProvider"/> and hands every parsed
/// item to <c>deliver</c>.
/// <para>
/// Stopping closes politely: <see cref="RunAsync"/> sends a Close frame, keeps delivering what still arrives and ends when the
/// server answers (or after a short timeout). A message that has been received completely is always delivered, so stopping never
/// throws received data away; the delegate decides how long delivery may block. The idle timer runs only while waiting for a
/// frame: a slow consumer (backpressure) is not a stall.
/// </para>
/// </summary>
internal sealed class ProviderConnection : IAsyncDisposable
{
    private const int ChunkSize = 8 * 1024;

    /// <summary>How much of a message that cannot be decoded is kept in quarantine (the rest would only bloat the table).</summary>
    private const int RawPreviewBytes = 4 * 1024;

    private static readonly TimeSpan CloseTimeout = TimeSpan.FromSeconds(2);
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private readonly WebSocket _socket;
    private readonly ProviderOptions _options;
    private readonly IProviderProtocol _protocol;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly AdmissionCounter _admissions;
    private readonly byte[] _chunk = new byte[ChunkSize];
    private readonly TaskCompletionSource _firstData = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private WebSocketCloseStatus _closeWith = WebSocketCloseStatus.NormalClosure;

    private ProviderConnection(WebSocket socket, ProviderOptions options, IProviderProtocol protocol, TimeProvider time, ILogger logger, AdmissionCounter admissions)
    {
        _socket = socket;
        _options = options;
        _protocol = protocol;
        _time = time;
        _logger = logger;
        _admissions = admissions;
    }

    /// <summary>Completes when the first data (records or a quarantined message) arrived: the signal to switch during rotation.</summary>
    public Task FirstDataReceived => _firstData.Task;

    /// <summary>Connects and sends the subscribe messages, both within <see cref="ProviderOptions.ConnectTimeout"/>.</summary>
    /// <exception cref="TimeoutException">Connecting or subscribing took longer than the connect timeout.</exception>
    public static async Task<ProviderConnection> ConnectAsync(
        IWebSocketConnector connector,
        ProviderOptions options,
        IProviderProtocol protocol,
        TimeProvider time,
        ILogger logger,
        AdmissionCounter admissions,
        CancellationToken cancellationToken,
        Func<Task>? beforeSubscribe = null)
    {
        using var timeout = new CancellationTokenSource(options.ConnectTimeout, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
        ProviderConnection? connection = null;
        try
        {
            protocol = protocol.OpenSession();
            var socket = await connector.ConnectAsync(options, protocol, linked.Token);
            connection = new ProviderConnection(socket, options, protocol, time, logger, admissions);
            if (beforeSubscribe is not null) await beforeSubscribe();
            foreach (var message in protocol.CreateSubscribeMessages())
            {
                await connection.SendAsync(message, linked.Token);
            }

            logger.Connected(options.Id);
            return connection;
        }
        catch (Exception ex)
        {
            if (connection is not null)
            {
                await connection.DisposeAsync();
            }

            if (ex is OperationCanceledException && timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException($"Connecting to {options.Id} took longer than {options.ConnectTimeout.TotalSeconds:0.#} s.", ex);
            }

            throw;
        }
    }

    /// <summary>
    /// Receives until the server closes the socket (returns) or something goes wrong (throws: idle timeout, socket error, a fatal
    /// notice, a parser exception). When <paramref name="stop"/> fires the connection is closed politely and the call returns once the
    /// server has answered; it throws <see cref="OperationCanceledException"/> if the server does not answer in time.
    /// </summary>
    public async Task<SessionEnd> RunAsync(Func<ParsedItem, ValueTask> deliver, CancellationToken stop)
    {
        // Cancelling a pending receive aborts a ClientWebSocket, so the receive loop is never cancelled by the stop itself: the
        // stop sends the Close frame and the server's answer ends the loop. Only if that answer never comes this token aborts it.
        using var closeDeadline = new CancellationTokenSource(Timeout.InfiniteTimeSpan, _time);
        using var running = CancellationTokenSource.CreateLinkedTokenSource(stop);
        var receiving = ReceiveLoopAsync(deliver, closeDeadline.Token);
        var stopped = Task.Delay(Timeout.InfiniteTimeSpan, running.Token);
        try
        {
            if (await Task.WhenAny(receiving, stopped) != receiving)
            {
                await CloseGracefullyAsync(closeDeadline);
            }

            return await receiving;
        }
        finally
        {
            // Releases the wait on the stop token whichever way the session ended.
            await running.CancelAsync();
        }
    }

    private async Task<SessionEnd> ReceiveLoopAsync(Func<ParsedItem, ValueTask> deliver, CancellationToken closeDeadline)
    {
        var message = new ArrayBufferWriter<byte>();
        var messageType = WebSocketMessageType.Text;

        while (true)
        {
            closeDeadline.ThrowIfCancellationRequested();
            var frame = await ReceiveFrameAsync(closeDeadline);
            if (frame.MessageType == WebSocketMessageType.Close)
            {
                return new SessionEnd(_socket.CloseStatus, _socket.CloseStatusDescription);
            }

            if (message.WrittenCount == 0)
            {
                messageType = frame.MessageType;
            }

            if (message.WrittenCount + frame.Count > _options.MaxMessageBytes)
            {
                await RejectOversizedAsync(deliver);
                return new SessionEnd(WebSocketCloseStatus.MessageTooBig, "message too big");
            }

            message.Write(_chunk.AsSpan(0, frame.Count));
            if (frame.EndOfMessage)
            {
                await HandleMessageAsync(messageType, message.WrittenMemory, deliver, closeDeadline);
                message.ResetWrittenCount();
            }
        }
    }

    private async Task CloseGracefullyAsync(CancellationTokenSource closeDeadline)
    {
        closeDeadline.CancelAfter(CloseTimeout);
        try
        {
            if (_socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
            {
                await _socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, closeDeadline.Token);
            }
        }
        catch (Exception ex)
        {
            // The receive loop meets the broken socket next and ends the session.
            _logger.CloseFailed(_options.Id, ex);
        }
    }

    /// <summary>
    /// Waits for the next frame. Each wait has its own idle timer, so a timer that fires just as a frame arrives can never
    /// poison the next wait (a false stall).
    /// </summary>
    private async ValueTask<ValueWebSocketReceiveResult> ReceiveFrameAsync(CancellationToken closeDeadline)
    {
        using var idle = new CancellationTokenSource(_options.IdleTimeout, _time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(closeDeadline, idle.Token);
        try
        {
            return await _socket.ReceiveAsync(_chunk.AsMemory(), linked.Token);
        }
        catch (Exception ex) when (idle.IsCancellationRequested && !closeDeadline.IsCancellationRequested
                                   && ex is OperationCanceledException or WebSocketException)
        {
            throw new IdleTimeoutException(_options.Id, _options.IdleTimeout);
        }
    }

    private async ValueTask HandleMessageAsync(
        WebSocketMessageType type,
        ReadOnlyMemory<byte> payload,
        Func<ParsedItem, ValueTask> deliver,
        CancellationToken cancellationToken)
    {
        if (Aggregator.Core.LabTrace.Enabled)
            Aggregator.Core.LabTrace.Write("ws.received", new { provider = _options.Id, type = type.ToString(), payload = Encoding.UTF8.GetString(payload.Span) });
        if (type == WebSocketMessageType.Binary && !_protocol.AcceptsBinaryJson)
        {
            const int previewBytes = 64;
            var preview = Convert.ToBase64String(payload.Span[..Math.Min(payload.Length, previewBytes)]);
            await RejectAsync(
                deliver,
                new ParseFailure(RejectReasonCodes.Malformed, "binary frames are not supported"),
                $"[binary frame, {payload.Length} bytes] {preview}");
            return;
        }

        string text;
        try
        {
            text = StrictUtf8.GetString(payload.Span);
        }
        catch (DecoderFallbackException)
        {
            var preview = Encoding.UTF8.GetString(payload.Span[..Math.Min(payload.Length, RawPreviewBytes)]);
            await RejectAsync(deliver, new ParseFailure(RejectReasonCodes.Malformed, $"invalid UTF-8 in a message of {payload.Length} bytes"), preview);
            return;
        }

        switch (_protocol.Parse(text, _time.GetUtcNow()))
        {
            case RecordsMessage records:
                foreach (var item in records.Items) _admissions.Receive(item);
                foreach (var item in records.Items)
                {
                    await DeliverAsync(deliver, item);
                }

                break;
            case MalformedMessage malformed:
                await RejectAsync(deliver, new ParseFailure(malformed.ReasonCode, malformed.Reason), malformed.RawPayload);
                break;
            case PingMessage { ReplyText: { } reply }:
                await SendAsync(reply, cancellationToken);
                break;
            case ServerNoticeMessage { Code: "10028", Fatal: true } notice:
                throw new ProviderConnectException(notice.Text, System.Net.HttpStatusCode.TooManyRequests, TimeSpan.FromSeconds(1));
            case ServerNoticeMessage { Fatal: true } notice:
                throw new ProviderFatalNoticeException(notice.Code, notice.Text);
            case ServerNoticeMessage notice:
                _logger.ServerNotice(_options.Id, notice.Code, notice.Text);
                break;

            // Subscribed and heartbeat messages need no action: the frame itself already reset the idle timer.
        }
    }

    private ValueTask RejectOversizedAsync(Func<ParsedItem, ValueTask> deliver)
    {
        _closeWith = WebSocketCloseStatus.MessageTooBig;

        // No content was kept, so the marker carries the time: each incident is its own quarantine row.
        return RejectAsync(
            deliver,
            new ParseFailure(RejectReasonCodes.Oversized, $"message exceeds {_options.MaxMessageBytes} bytes"),
            $"[message larger than {_options.MaxMessageBytes} bytes, not buffered, received at {_time.GetUtcNow():O}]");
    }

    private ValueTask RejectAsync(Func<ParsedItem, ValueTask> deliver, ParseFailure failure, string rawPayload)
    {
        var item = new ParsedItem(null, null, null, failure.ToRejection(_options.Id, rawPayload, _time.GetUtcNow()));
        _admissions.Receive(item);
        return DeliverAsync(deliver, item);
    }

    private ValueTask DeliverAsync(Func<ParsedItem, ValueTask> deliver, ParsedItem item)
    {
        _firstData.TrySetResult();
        return deliver(item);
    }

    private ValueTask SendAsync(string text, CancellationToken cancellationToken)
    {
        ReadOnlyMemory<byte> bytes = Encoding.UTF8.GetBytes(text);
        return _socket.SendAsync(bytes, WebSocketMessageType.Text, endOfMessage: true, cancellationToken);
    }

    /// <summary>Closes politely when the socket is still usable (never longer than a short timeout) and always releases it.</summary>
    public async ValueTask DisposeAsync()
    {
        try
        {
            if (_socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
            {
                using var timeout = new CancellationTokenSource(CloseTimeout, _time);
                await _socket.CloseOutputAsync(_closeWith, null, timeout.Token);
            }
        }
        catch (Exception ex)
        {
            _logger.CloseFailed(_options.Id, ex);
        }
        finally
        {
            _socket.Dispose();
        }
    }
}
