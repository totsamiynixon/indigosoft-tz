using System.Net.WebSockets;
using Simulator.Faults;
using Simulator.Protocols;

namespace Simulator.Streaming;

/// <summary>
/// Owns the socket of one client: a receive loop (subscribe, pong), a send loop draining the bounded queue and the close
/// handshake. All protocol timing lives in <see cref="StreamHub"/>; this class only moves bytes. The connection ends when
/// its session is kicked (by the hub, by a fault, by the client leaving or by an I/O failure); both loops are awaited here.
/// </summary>
internal sealed class ConnectionHandler(
    IProviderProtocol protocol,
    StreamHub hub,
    FaultState faults,
    HandshakeGate gate,
    Simulator.Api.HistoryQuota credits,
    TimeProvider time,
    ILogger<ConnectionHandler> logger)
{
    private const int MaxClientMessageBytes = 1024;

    public async Task HandleAsync(HttpContext context)
    {
        if (gate.Reject(context))
        {
            return;
        }

        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        using var socket = await context.WebSockets.AcceptWebSocketAsync();
        var session = hub.Connect();
        logger.ClientConnected(session.Id);
        try
        {
            await RunAsync(socket, session, context.Connection.RemoteIpAddress?.ToString() ?? "local", context.RequestAborted);
        }
        finally
        {
            hub.Disconnect(session);
        }
    }

    private async Task RunAsync(WebSocket socket, ClientSession session, string peer, CancellationToken requestAborted)
    {
        // Cancelled when the request is aborted or, after a kick, when the grace period for the close handshake is over.
        using var io = CancellationTokenSource.CreateLinkedTokenSource(requestAborted, session.GraceToken);
        var receiving = ReceiveAsync(socket, session, peer, io.Token);
        try
        {
            await SendAsync(socket, session, io.Token);
        }
        finally
        {
            // Whatever ended the sender, the receiver must end too: kicking arms the grace period that stops it.
            session.Kick(CloseRequest.ClientClosed);
            await receiving;
        }
    }

    private async Task ReceiveAsync(WebSocket socket, ClientSession session, string peer, CancellationToken io)
    {
        var buffer = new byte[MaxClientMessageBytes + 1];
        var length = 0;
        try
        {
            while (true)
            {
                var result = await socket.ReceiveAsync(buffer.AsMemory(length), io);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    return;
                }

                length += result.Count;
                if (length > MaxClientMessageBytes)
                {
                    session.Kick(CloseRequest.MessageTooBig);
                    return;
                }

                if (!result.EndOfMessage)
                {
                    continue;
                }

                if (result.MessageType == WebSocketMessageType.Text)
                {
                    Dispatch(session, peer, buffer.AsSpan(0, length));
                }

                length = 0;
            }
        }
        catch (OperationCanceledException)
        {
            // The request was aborted, or the close handshake did not complete within the grace period.
        }
        catch (WebSocketException ex)
        {
            logger.ClientConnectionLost(session.Id, ex);
        }
        finally
        {
            session.Kick(CloseRequest.ClientClosed);
        }
    }

    private void Dispatch(ClientSession session, string peer, ReadOnlySpan<byte> message)
    {
        if (protocol.Parse(message) is { } request)
        {
            if (protocol is DeribitProtocol deribit && !credits.AdmitDeribitSubscription(peer))
            {
                hub.SendNotice(session, deribit.TooManyRequests(request));
                return;
            }
            hub.Subscribe(session, request);
        }
        else
        {
            logger.ClientMessageIgnored(session.Id, message.Length);
        }
    }

    private async Task SendAsync(WebSocket socket, ClientSession session, CancellationToken io)
    {
        var kicked = session.KickToken;
        try
        {
            await foreach (var frame in session.Reader.ReadAllAsync(kicked))
            {
                // The reader hands over queued frames without looking at the token; a kicked client gets no more of them.
                kicked.ThrowIfCancellationRequested();
                await WaitOutSendFaultsAsync(kicked);
                await socket.SendAsync(
                    frame.Payload,
                    frame.IsBinary ? WebSocketMessageType.Binary : WebSocketMessageType.Text,
                    endOfMessage: true,
                    io);
                if (Aggregator.Core.LabTrace.Enabled)
                    Aggregator.Core.LabTrace.Write("exchange.frame", new { protocol.WebSocketPath, frame.IsBinary, payload = System.Text.Encoding.UTF8.GetString(frame.Payload) });
            }
        }
        catch (OperationCanceledException)
        {
            // Kicked while waiting for a frame or a fault pause, or the request was aborted: go on to the close handshake.
        }
        catch (WebSocketException ex)
        {
            logger.ClientConnectionLost(session.Id, ex);
        }

        await CloseAsync(socket, session, io);
    }

    private async Task WaitOutSendFaultsAsync(CancellationToken kicked)
    {
        var delay = faults.SendDelay;
        if (delay > TimeSpan.Zero)
        {
            await Task.Delay(delay, time, kicked);
        }

        await faults.WaitWhileStalledAsync(kicked);
    }

    private async Task CloseAsync(WebSocket socket, ClientSession session, CancellationToken io)
    {
        var request = session.CloseRequest ?? CloseRequest.ClientClosed;
        logger.ClientClosing(session.Id, request.Status, request.Description, request.Abort);
        if (request.Abort)
        {
            socket.Abort();
            return;
        }

        if (socket.State is not (WebSocketState.Open or WebSocketState.CloseReceived))
        {
            return;
        }

        try
        {
            await socket.CloseOutputAsync(request.Status, request.Description, io);
        }
        catch (OperationCanceledException)
        {
            // The peer did not take the close frame within the grace period: drop the connection.
            socket.Abort();
        }
        catch (WebSocketException ex)
        {
            logger.ClientConnectionLost(session.Id, ex);
        }
    }
}
