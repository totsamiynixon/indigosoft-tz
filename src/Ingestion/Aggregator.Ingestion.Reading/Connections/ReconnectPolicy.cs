namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>
/// Reconnect timing, pure: exponential backoff with full jitter (delay = jitter * min(max, base * 2^attempt)).
/// The attempt counter is owned by the caller and is reset only after a connection stayed up for the stable threshold.
/// </summary>
internal sealed class ReconnectPolicy(ReadingOptions options, Func<double> jitter)
{
    private const int MaxExponent = 30;

    /// <summary>Safety clamp: a server must not be able to park a reader for days (or overflow a timer) with one header.</summary>
    private static readonly TimeSpan MaxRetryAfter = TimeSpan.FromMinutes(5);

    /// <summary>The counter for the next failure: back to zero only when the last connection was stable, otherwise unchanged.</summary>
    public int AttemptAfterSession(int attempt, TimeSpan? connectedFor) =>
        connectedFor >= options.StableConnectionThreshold ? 0 : attempt;

    public ReconnectDecision Decide(int attempt, FailureKind kind, TimeSpan? retryAfter = null)
    {
        if (kind == FailureKind.Fatal)
        {
            return new ReconnectDecision(options.ReconnectMaxDelay, NeedsAttention: true);
        }

        var delay = FullJitter(attempt);
        if (kind == FailureKind.RateLimited && retryAfter is { } requested)
        {
            var floor = requested < MaxRetryAfter ? requested : MaxRetryAfter;
            if (floor > delay)
            {
                delay = floor;
            }
        }

        return new ReconnectDecision(delay, NeedsAttention: false);
    }

    private TimeSpan FullJitter(int attempt)
    {
        var capMs = Math.Min(
            options.ReconnectMaxDelay.TotalMilliseconds,
            options.ReconnectBaseDelay.TotalMilliseconds * Math.Pow(2, Math.Min(attempt, MaxExponent)));
        return TimeSpan.FromMilliseconds(Math.Clamp(jitter(), 0, 1) * capMs);
    }
}
