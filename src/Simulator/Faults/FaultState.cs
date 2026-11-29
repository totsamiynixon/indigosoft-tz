namespace Simulator.Faults;

/// <summary>
/// The timed faults that are active right now. Written by the control API and the chaos service, read by the generator loop,
/// the handshake and every client's sender. Each fault is an independent lock-free <see cref="Fault{T}"/>, so a reader never
/// waits for a writer and a writer never waits for the generator.
/// </summary>
internal sealed class FaultState(TimeProvider time) : IDisposable
{
    private readonly Fault<bool> _stall = new(time);
    private readonly Fault<TimeSpan> _slow = new(time);
    private readonly Fault<double> _duplicates = new(time);
    private readonly Fault<double> _conflicts = new(time);
    private readonly Fault<double> _burst = new(time);
    private readonly Fault<int> _unavailable = new(time);
    private readonly Fault<int> _rateLimit = new(time);

    /// <summary>Sockets stay open but nothing is sent: no data, no heartbeat, no ping.</summary>
    public bool IsStalled => _stall.IsActive;

    /// <summary>Pause before every send.</summary>
    public TimeSpan SendDelay => _slow.TryGet(out var delay) ? delay : TimeSpan.Zero;

    public double DuplicateRate => _duplicates.TryGet(out var rate) ? rate : 0;

    public double ConflictRate => _conflicts.TryGet(out var rate) ? rate : 0;

    public double RateMultiplier => _burst.TryGet(out var multiplier) ? multiplier : 1;

    /// <summary>HTTP status every handshake is refused with, while an outage is active.</summary>
    public int? UnavailableStatus => _unavailable.TryGet(out var status) ? status : null;

    /// <summary>The <c>Retry-After</c> seconds every handshake is refused with (429), while a rate limit is active.</summary>
    public int? RetryAfterSeconds => _rateLimit.TryGet(out var seconds) ? seconds : null;

    public void Stall(TimeSpan duration) => _stall.Start(true, duration);

    public void Slow(TimeSpan delay, TimeSpan duration) => _slow.Start(delay, duration);

    public void Duplicates(double rate, TimeSpan duration) => _duplicates.Start(rate, duration);

    public void Conflicts(double rate, TimeSpan duration) => _conflicts.Start(rate, duration);

    public void Burst(double multiplier, TimeSpan duration) => _burst.Start(multiplier, duration);

    public void Unavailable(int status, TimeSpan duration) => _unavailable.Start(status, duration);

    public void RateLimit(int retryAfterSeconds, TimeSpan duration) => _rateLimit.Start(retryAfterSeconds, duration);

    /// <summary>Completes when no stall is active (immediately if there is none). Reset ends a stall at once.</summary>
    public Task WaitWhileStalledAsync(CancellationToken cancellationToken) => _stall.WaitUntilEndedAsync(cancellationToken);

    public void Reset()
    {
        _stall.Clear();
        _slow.Clear();
        _duplicates.Clear();
        _conflicts.Clear();
        _burst.Clear();
        _unavailable.Clear();
        _rateLimit.Clear();
    }

    /// <summary>Releases the timers of the faults that are still active.</summary>
    public void Dispose() => Reset();
}
