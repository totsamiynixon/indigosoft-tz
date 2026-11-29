namespace Aggregator.Integrations.Core;

/// <summary>A backfill page could not be obtained (HTTP failure, rate limit, timeout, malformed body). The caller decides when to retry.</summary>
public sealed class BackfillException : Exception
{
    public BackfillException(string message, int? statusCode = null, TimeSpan? retryAfter = null, Exception? innerException = null)
        : base(message, innerException)
    {
        StatusCode = statusCode;
        RetryAfter = retryAfter;
    }

    /// <summary>HTTP status of the failed response, null when there was none (network error, timeout, bad body).</summary>
    public int? StatusCode { get; }

    /// <summary>Server-requested pause (Retry-After) when it sent one.</summary>
    public TimeSpan? RetryAfter { get; }
}
