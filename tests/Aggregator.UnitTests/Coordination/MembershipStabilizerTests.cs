using Aggregator.Coordination.Postgres;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;

namespace Aggregator.UnitTests.Coordination;

public sealed class MembershipStabilizerTests
{
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(15);

    private readonly FakeTimeProvider _time = new();

    [Fact]
    public void First_observation_is_adopted_at_once() =>
        new MembershipStabilizer(Window, _time).Observe(3).Should().Be(3);

    [Fact]
    public void A_change_is_adopted_only_after_it_lasted_for_the_window()
    {
        var stabilizer = new MembershipStabilizer(Window, _time);
        stabilizer.Observe(1);

        _time.Advance(TimeSpan.FromSeconds(5));
        stabilizer.Observe(2).Should().Be(1);
        _time.Advance(TimeSpan.FromSeconds(14));
        stabilizer.Observe(2).Should().Be(1);
        _time.Advance(TimeSpan.FromSeconds(1));
        stabilizer.Observe(2).Should().Be(2);
    }

    [Fact]
    public void A_flapping_count_never_changes_the_stable_value()
    {
        var stabilizer = new MembershipStabilizer(Window, _time);
        stabilizer.Observe(1);

        for (var i = 0; i < 20; i++)
        {
            _time.Advance(TimeSpan.FromSeconds(5));
            stabilizer.Observe(i % 2 == 0 ? 2 : 1).Should().Be(1);
        }
    }

    [Fact]
    public void A_different_candidate_restarts_the_window()
    {
        var stabilizer = new MembershipStabilizer(Window, _time);
        stabilizer.Observe(1);
        stabilizer.Observe(2);
        _time.Advance(TimeSpan.FromSeconds(10));
        stabilizer.Observe(3).Should().Be(1);

        _time.Advance(TimeSpan.FromSeconds(10));

        stabilizer.Observe(3).Should().Be(1);
        _time.Advance(TimeSpan.FromSeconds(5));
        stabilizer.Observe(3).Should().Be(3);
    }
}
