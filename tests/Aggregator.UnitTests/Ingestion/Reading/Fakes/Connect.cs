using System.Net.WebSockets;
using System.Net;
using Aggregator.Ingestion.Reading.Connections;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

internal static class Connect
{
    public static ConnectStep To(ScriptedSocket socket) => _ => Task.FromResult<WebSocket>(socket);

    /// <summary>The server answers the handshake with an HTTP status instead of upgrading.</summary>
    public static ConnectStep Status(HttpStatusCode status, TimeSpan? retryAfter = null) =>
        _ => throw new ProviderConnectException($"handshake answered {(int)status}", status, retryAfter);

    public static ConnectStep Refused() =>
        _ => throw new ProviderConnectException("connection refused", null, null);

    /// <summary>The server accepts the TCP connection and never answers.</summary>
    public static ConnectStep Hang() =>
        async cancellationToken =>
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            throw new InvalidOperationException("unreachable");
        };
}
