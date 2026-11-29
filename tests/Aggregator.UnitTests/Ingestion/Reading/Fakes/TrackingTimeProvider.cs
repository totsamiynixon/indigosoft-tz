using System.Threading.Channels;
using Microsoft.Extensions.Time.Testing;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

/// <summary>
/// A fake clock that reports every timer it arms, so a test can wait for "the reader now sleeps for exactly X" and then
/// advance the clock by exactly X: deterministic, no real sleeping. The report is made after the timer is armed.
/// </summary>
internal sealed class TrackingTimeProvider : FakeTimeProvider
{
    private static readonly TimeSpan SafetyNet = TimeSpan.FromSeconds(10);

    private readonly Channel<TimeSpan> _armed = Channel.CreateUnbounded<TimeSpan>();

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var inner = base.CreateTimer(callback, state, dueTime, period);
        Report(dueTime);
        return new TrackedTimer(inner, Report);
    }

    /// <summary>Waits until a timer with exactly this due time has been armed (timers armed earlier with other values are skipped).</summary>
    public async Task WaitForTimerAsync(TimeSpan due)
    {
        using var timeout = new CancellationTokenSource(SafetyNet);
        try
        {
            while (await _armed.Reader.ReadAsync(timeout.Token) != due)
            {
            }
        }
        catch (OperationCanceledException)
        {
            throw new TimeoutException($"No timer with due time {due} was armed.");
        }
    }

    /// <summary>Waits for the timer, then lets exactly that much time pass.</summary>
    public async Task FireAsync(TimeSpan due)
    {
        await WaitForTimerAsync(due);
        Advance(due);
    }

    private void Report(TimeSpan due)
    {
        if (due >= TimeSpan.Zero)
        {
            _armed.Writer.TryWrite(due);
        }
    }
}
