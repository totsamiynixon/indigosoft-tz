namespace Aggregator.Integrations.Deribit.History;

// Call under the admission gate. Rates model the default non-matching-engine request class.
internal sealed class DeribitRequestCredits(TimeProvider time, int capacity = 50_000, int requestCost = 500)
{
    private const double RefillPerSecond = 10_000;
    private double _available = capacity;
    private long _last = time.GetTimestamp();

    public TimeSpan TryTake()
    {
        var now = time.GetTimestamp();
        _available = Math.Min(capacity, _available + time.GetElapsedTime(_last, now).TotalSeconds * RefillPerSecond);
        _last = now;
        if (_available < requestCost) return TimeSpan.FromMilliseconds(Math.Ceiling((requestCost - _available) * 1000 / RefillPerSecond));
        _available -= requestCost;
        return TimeSpan.Zero;
    }
}
