using System.Net.WebSockets;
using System.Net;

namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>
/// Why a connection ended: how the reader backs off (<see cref="Kind"/>, <see cref="RetryAfter"/>) and a low-cardinality
/// <see cref="Reason"/> used as a metric tag, e.g. <c>close:1001</c>, <c>http:503</c>, <c>idle_timeout</c>.
/// </summary>
internal readonly record struct ConnectionFailure(FailureKind Kind, string Reason, TimeSpan? RetryAfter = null)
{
    /// <summary>The server (or this side after an oversized message) closed the socket: reconnect, the close code is kept.</summary>
    public static ConnectionFailure Of(SessionEnd end) =>
        new(FailureKind.Transient, end.CloseStatus is { } status ? $"close:{(int)status}" : "close");

    public static ConnectionFailure Of(Exception exception) => exception switch
    {
        ProviderConnectException { StatusCode: HttpStatusCode.TooManyRequests } e => new(FailureKind.RateLimited, "http:429", e.RetryAfter),
        ProviderConnectException { StatusCode: HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden } e => new(FailureKind.Fatal, $"http:{(int)e.StatusCode!.Value}"),
        ProviderConnectException { StatusCode: { } status } => new(FailureKind.Transient, $"http:{(int)status}"),
        ProviderConnectException => new(FailureKind.Transient, "connect_failed"),
        ProviderFatalNoticeException => new(FailureKind.Fatal, "fatal_notice"),
        TimeoutException => new(FailureKind.Transient, "connect_timeout"),
        IdleTimeoutException => new(FailureKind.Transient, "idle_timeout"),
        WebSocketException => new(FailureKind.Transient, "socket_error"),
        _ => new(FailureKind.Transient, $"error:{exception.GetType().Name}"),
    };
}
