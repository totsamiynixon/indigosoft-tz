using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Reading.History;

/// <summary>
/// Follows (epoch, seq) of one provider. The sequence of an epoch starts at 1, so a different epoch restarts the tracking without
/// a false gap: seq 1 is simply the next record. If the first record seen in the new epoch is later than 1, the provider restarted
/// while we were not reading and the records before it are a real gap. The very first record ever seen (no checkpoint) is the
/// start of the stream, not a gap.
/// Not thread-safe by design: only the provider's single processing loop touches it.
/// </summary>
internal sealed class SequenceTracker(SequenceCheckpoint? resumeFrom)
{
    private const long FirstSequence = 1;

    private bool _hasState = resumeFrom is not null;
    private long _epoch = resumeFrom?.Epoch ?? 0;
    private long _last = resumeFrom?.Seq ?? 0;

    public SequenceObservation Observe(long epoch, long seq)
    {
        var epochChanged = _hasState && epoch != _epoch;
        if (_hasState && (epoch < _epoch || (epoch == _epoch && seq <= _last)))
        {
            // Replay still goes through the batch writer. Keep the highest observed position.
            return default;
        }

        var expected = (_hasState, epochChanged) switch
        {
            (false, _) => seq,
            (true, true) => FirstSequence,
            _ => _last + 1,
        };

        _hasState = true;
        _epoch = epoch;
        _last = seq;
        return seq <= expected
            ? new SequenceObservation(epochChanged)
            : new SequenceObservation(epochChanged, expected, seq - 1);
    }
}
