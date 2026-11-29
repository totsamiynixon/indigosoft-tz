using System.Net;

namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>The handshake failed. <see cref="StatusCode"/> is the HTTP status of the refusal, null when the server never answered.</summary>
public sealed class ProviderConnectException(string message, HttpStatusCode? statusCode, TimeSpan? retryAfter, Exception? inner = null)
    : Exception(message, inner)
{
    public HttpStatusCode? StatusCode { get; } = statusCode;

    /// <summary>The server-requested pause (Retry-After, seconds or date form) when it sent one.</summary>
    public TimeSpan? RetryAfter { get; } = retryAfter;
}
