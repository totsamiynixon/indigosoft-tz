namespace Aggregator.Coordination.Postgres;

/// <summary>
/// Turns raw live-instance counts into a stable one. A higher count (an instance joined) is adopted only after it was observed
/// continuously for the window, so a flapping instance does not make the others hand providers over and take them back. A lower
/// count (an instance left) is adopted at once: hand-overs are driven by growth only, while a departed instance's providers sit
/// unread until somebody takes them, so waiting would only prolong that. Not thread-safe: used by the coordinator loop only.
/// </summary>
internal sealed class MembershipStabilizer(TimeSpan window, TimeProvider timeProvider)
{
    private int? _stable;
    private int _candidate;
    private long _candidateSince;

    public int Observe(int observed)
    {
        if (_stable is not { } stable || observed <= stable)
        {
            _stable = observed;
            _candidate = 0;
            return observed;
        }

        var now = timeProvider.GetTimestamp();
        if (observed != _candidate)
        {
            _candidate = observed;
            _candidateSince = now;
        }

        if (timeProvider.GetElapsedTime(_candidateSince, now) < window)
        {
            return stable;
        }

        _stable = observed;
        _candidate = 0;
        return observed;
    }
}
