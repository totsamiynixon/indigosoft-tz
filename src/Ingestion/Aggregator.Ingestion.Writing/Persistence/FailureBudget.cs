namespace Aggregator.Ingestion.Writing.Persistence;

/// <summary>How long the database may keep failing before the caller stops waiting for it.</summary>
internal sealed class FailureBudget(TimeSpan limit, TimeProvider time)
{
    private long? _firstFailure;

    public bool Exhausted { get; private set; }

    public static FailureBudget Unlimited(TimeProvider time) => new(Timeout.InfiniteTimeSpan, time);

    /// <summary>Notes a failure. Returns true when the budget is used up and the caller must give up.</summary>
    public bool RegisterFailure()
    {
        _firstFailure ??= time.GetTimestamp();
        Exhausted = limit != Timeout.InfiniteTimeSpan && time.GetElapsedTime(_firstFailure.Value) >= limit;
        return Exhausted;
    }

    /// <summary>The database committed something: a later failure starts a new period of failing.</summary>
    public void Reset()
    {
        _firstFailure = null;
        Exhausted = false;
    }
}
