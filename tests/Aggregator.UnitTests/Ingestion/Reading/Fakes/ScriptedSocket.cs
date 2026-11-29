using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;
using System.Threading.Channels;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

/// <summary>An in-memory WebSocket: the test plays the server by queueing frames, and inspects what the client sent.</summary>
internal sealed class ScriptedSocket : WebSocket
{
    private readonly Channel<Inbound> _inbound = Channel.CreateUnbounded<Inbound>();
    private readonly ConcurrentQueue<string> _sent = new();
    private volatile WebSocketState _state = WebSocketState.Open;
    private WebSocketCloseStatus? _closeStatus;
    private string? _closeDescription;

    public IReadOnlyCollection<string> Sent => _sent;

    /// <summary>Frames the server queued that the client has not read yet (what a full TCP buffer would hold back).</summary>
    public int PendingFrames => _inbound.Reader.Count;

    public bool Disposed { get; private set; }

    /// <summary>Close status the client used when it closed its side.</summary>
    public WebSocketCloseStatus? LocalCloseStatus { get; private set; }

    public override WebSocketState State => _state;

    public override WebSocketCloseStatus? CloseStatus => _closeStatus;

    public override string? CloseStatusDescription => _closeDescription;

    public override string? SubProtocol => null;

    public ScriptedSocket Text(string text, bool endOfMessage = true) =>
        Raw(Encoding.UTF8.GetBytes(text), WebSocketMessageType.Text, endOfMessage);

    public ScriptedSocket Raw(byte[] bytes, WebSocketMessageType type, bool endOfMessage = true)
    {
        _inbound.Writer.TryWrite(new DataFrame(type, bytes, endOfMessage));
        return this;
    }

    public ScriptedSocket ServerClose(WebSocketCloseStatus status = WebSocketCloseStatus.EndpointUnavailable, string? description = null)
    {
        _inbound.Writer.TryWrite(new CloseFrame(status, description));
        return this;
    }

    /// <summary>The next receive throws, like a reset connection.</summary>
    public ScriptedSocket ServerFail(Exception error)
    {
        _inbound.Writer.TryWrite(new Failure(error));
        return this;
    }

    public override async ValueTask<ValueWebSocketReceiveResult> ReceiveAsync(Memory<byte> buffer, CancellationToken cancellationToken)
    {
        switch (await _inbound.Reader.ReadAsync(cancellationToken))
        {
            case DataFrame frame:
                frame.Data.CopyTo(buffer.Span);
                return new ValueWebSocketReceiveResult(frame.Data.Length, frame.Type, frame.EndOfMessage);
            case CloseFrame close:
                _state = WebSocketState.CloseReceived;
                _closeStatus = close.Status;
                _closeDescription = close.Description;
                return new ValueWebSocketReceiveResult(0, WebSocketMessageType.Close, true);
            case Failure failure:
                throw failure.Error;
            default:
                throw new InvalidOperationException("Unknown scripted frame.");
        }
    }

    public override async Task<WebSocketReceiveResult> ReceiveAsync(ArraySegment<byte> buffer, CancellationToken cancellationToken)
    {
        var result = await ReceiveAsync(buffer.AsMemory(), cancellationToken);
        return new WebSocketReceiveResult(result.Count, result.MessageType, result.EndOfMessage, _closeStatus, _closeDescription);
    }

    public override ValueTask SendAsync(ReadOnlyMemory<byte> buffer, WebSocketMessageType messageType, bool endOfMessage, CancellationToken cancellationToken)
    {
        _sent.Enqueue(Encoding.UTF8.GetString(buffer.Span));
        return ValueTask.CompletedTask;
    }

    public override Task SendAsync(ArraySegment<byte> buffer, WebSocketMessageType messageType, bool endOfMessage, CancellationToken cancellationToken) =>
        SendAsync(buffer.AsMemory(), messageType, endOfMessage, cancellationToken).AsTask();

    public override Task CloseOutputAsync(WebSocketCloseStatus closeStatus, string? statusDescription, CancellationToken cancellationToken)
    {
        if (_state == WebSocketState.Open) ServerClose(closeStatus, statusDescription);
        LocalCloseStatus = closeStatus;
        _state = WebSocketState.Closed;
        return Task.CompletedTask;
    }

    public override Task CloseAsync(WebSocketCloseStatus closeStatus, string? statusDescription, CancellationToken cancellationToken) =>
        CloseOutputAsync(closeStatus, statusDescription, cancellationToken);

    public override void Abort() => _state = WebSocketState.Aborted;

    public override void Dispose()
    {
        Disposed = true;
        _state = WebSocketState.Closed;
    }
}
