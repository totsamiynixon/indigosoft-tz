namespace Aggregator.Ingestion.Reading.History;

/// <param name="EpochChanged">The provider restarted since the previous item: tracking started over in the new epoch.</param>
/// <param name="GapFrom">First missing sequence (Gap only).</param>
/// <param name="GapTo">Last missing sequence, inclusive (Gap only).</param>
internal readonly record struct SequenceObservation(bool EpochChanged = false, long GapFrom = 0, long GapTo = 0)
{
    public bool HasGap => GapFrom > 0;
}
