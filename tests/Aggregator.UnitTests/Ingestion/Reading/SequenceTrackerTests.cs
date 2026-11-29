using Aggregator.Ingestion.Reading.History;
using Aggregator.Modules.Ticks.Contracts;
using AwesomeAssertions;

namespace Aggregator.UnitTests.Ingestion.Reading;

public sealed class SequenceTrackerTests
{
    [Fact]
    public void The_first_observation_is_in_order_whatever_its_sequence()
    {
        new SequenceTracker(null).Observe(epoch: 3, seq: 9000).HasGap.Should().BeFalse();
    }

    [Fact]
    public void Consecutive_sequences_are_in_order()
    {
        var tracker = new SequenceTracker(null);
        tracker.Observe(1, 1);

        tracker.Observe(1, 2).HasGap.Should().BeFalse();
        tracker.Observe(1, 3).HasGap.Should().BeFalse();
    }

    [Fact]
    public void A_skipped_range_is_reported_once_with_exact_bounds_and_tracking_continues_after_it()
    {
        var tracker = new SequenceTracker(null);
        tracker.Observe(1, 1);

        var gap = tracker.Observe(1, 5);

        gap.HasGap.Should().BeTrue();
        (gap.GapFrom, gap.GapTo).Should().Be((2L, 4L));
        tracker.Observe(1, 6).HasGap.Should().BeFalse();
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public void A_repeated_or_older_sequence_is_a_repeat_and_does_not_move_tracking_back(long seq)
    {
        var tracker = new SequenceTracker(null);
        tracker.Observe(1, 1);
        tracker.Observe(1, 2);
        tracker.Observe(1, 3);

        tracker.Observe(1, seq).HasGap.Should().BeFalse();
        tracker.Observe(1, 4).HasGap.Should().BeFalse();
    }

    [Fact]
    public void A_new_epoch_restarts_tracking_at_its_own_sequence()
    {
        var tracker = new SequenceTracker(null);
        tracker.Observe(1, 500);

        tracker.Observe(2, 1).EpochChanged.Should().BeTrue();
        tracker.Observe(2, 2).HasGap.Should().BeFalse();
        tracker.Observe(3, 77).EpochChanged.Should().BeTrue();
    }

    [Fact]
    public void Resuming_from_a_checkpoint_reports_the_missed_range_of_the_same_epoch()
    {
        var tracker = new SequenceTracker(new SequenceCheckpoint(Epoch: 4, Seq: 100));

        var observation = tracker.Observe(4, 130);

        observation.HasGap.Should().BeTrue();
        (observation.GapFrom, observation.GapTo).Should().Be((101L, 129L));
    }

    [Fact]
    public void Resuming_from_a_checkpoint_reports_no_gap_for_a_snapshot_that_replays_known_records()
    {
        var tracker = new SequenceTracker(new SequenceCheckpoint(4, 100));

        tracker.Observe(4, 98).HasGap.Should().BeFalse();
        tracker.Observe(4, 100).HasGap.Should().BeFalse();
        tracker.Observe(4, 101).HasGap.Should().BeFalse();
    }

    [Fact]
    public void Resuming_from_a_checkpoint_of_an_older_epoch_reports_the_epoch_change()
    {
        new SequenceTracker(new SequenceCheckpoint(4, 100)).Observe(5, 3).EpochChanged.Should().BeTrue();
    }
}
