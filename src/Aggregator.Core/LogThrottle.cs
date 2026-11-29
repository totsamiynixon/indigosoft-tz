namespace Aggregator.Core;

/// <summary>
/// Lets a repeating failure be logged at most once per interval (per key); metrics keep counting every occurrence.
/// Thread-safe. Keys must come from a small fixed set (provider ids, operation names): they are never evicted.
/// </summary>
public sealed class LogThrottle(TimeProvider time, TimeSpan interval)
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, long> _lastLogged = new(StringComparer.Ordinal);

    public bool TryAcquire(string key = "")
    {
        lock (_gate)
        {
            var now = time.GetTimestamp();
            if (_lastLogged.TryGetValue(key, out var last) && time.GetElapsedTime(last, now) < interval)
            {
                return false;
            }

            _lastLogged[key] = now;
            return true;
        }
    }
}
