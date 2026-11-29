namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

internal sealed class TrackedTimer(ITimer inner, Action<TimeSpan> report) : ITimer
{
    public bool Change(TimeSpan dueTime, TimeSpan period)
    {
        var changed = inner.Change(dueTime, period);
        report(dueTime);
        return changed;
    }

    public void Dispose() => inner.Dispose();

    public ValueTask DisposeAsync() => inner.DisposeAsync();
}
