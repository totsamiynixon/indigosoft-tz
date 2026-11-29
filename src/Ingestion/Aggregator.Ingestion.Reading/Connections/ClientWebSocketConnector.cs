using System.Net.Http.Headers;
using System.Net.WebSockets;
using System.Net;
using Aggregator.Integrations.Core;

namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>
/// The real connector. Enables the WebSocket keep-alive (ping every third of the idle timeout, pong due within the idle timeout)
/// so a half-open socket is torn down by the runtime as well as by the reader's own idle timer.
/// </summary>
public sealed class ClientWebSocketConnector(TimeProvider time) : IWebSocketConnector
{
    private static readonly TimeSpan MinKeepAliveInterval = TimeSpan.FromSeconds(1);

    public async Task<WebSocket> ConnectAsync(ProviderOptions options, IProviderProtocol protocol, CancellationToken cancellationToken)
    {
        var socket = new ClientWebSocket();
        try
        {
            socket.Options.CollectHttpResponseDetails = true;
            socket.Options.KeepAliveInterval = TimeSpan.FromTicks(Math.Max(options.IdleTimeout.Ticks / 3, MinKeepAliveInterval.Ticks));
            socket.Options.KeepAliveTimeout = options.IdleTimeout;
            var uri = protocol.ConfigureConnection(socket.Options, options.WebSocketUrl);
            await socket.ConnectAsync(uri, cancellationToken);
            return socket;
        }
        catch (WebSocketException ex)
        {
            var status = socket.HttpStatusCode == 0 ? (HttpStatusCode?)null : socket.HttpStatusCode;
            var retryAfter = ReadRetryAfter(socket);
            socket.Dispose();

            // The message names the provider, never the URL: the API key may be in its query string.
            throw new ProviderConnectException($"WebSocket handshake with {options.Id} failed: {ex.Message}", status, retryAfter, ex);
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    private TimeSpan? ReadRetryAfter(ClientWebSocket socket)
    {
        if (socket.HttpResponseHeaders is not { } headers
            || !headers.TryGetValue("Retry-After", out var values)
            || !RetryConditionHeaderValue.TryParse(values.FirstOrDefault(), out var retryAfter))
        {
            return null;
        }

        return retryAfter.Delta ?? retryAfter.Date - time.GetUtcNow();
    }
}
