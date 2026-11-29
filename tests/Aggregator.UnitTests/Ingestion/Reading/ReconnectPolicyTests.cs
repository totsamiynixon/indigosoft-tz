using Aggregator.Ingestion.Reading.Connections;
using Aggregator.Ingestion.Reading;
using AwesomeAssertions;

namespace Aggregator.UnitTests.Ingestion.Reading;

public sealed class ReconnectPolicyTests
{
    private static readonly ReadingOptions Options = new()
    {
        ReconnectBaseDelay = TimeSpan.FromMilliseconds(500),
        ReconnectMaxDelay = TimeSpan.FromSeconds(30),
        StableConnectionThreshold = TimeSpan.FromSeconds(30),
    };

    private static ReconnectPolicy WithJitter(double jitter) => new(Options, () => jitter);

    [Fact]
    public void Delay_doubles_with_every_attempt_until_the_cap()
    {
        var policy = WithJitter(1.0);

        var delays = Enumerable.Range(0, 9).Select(a => policy.Decide(a, FailureKind.Transient).Delay.TotalMilliseconds);

        delays.Should().Equal(500, 1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000);
    }

    [Fact]
    public void Full_jitter_scales_the_whole_delay_between_zero_and_the_cap()
    {
        WithJitter(0.0).Decide(3, FailureKind.Transient).Delay.Should().Be(TimeSpan.Zero);
        WithJitter(0.25).Decide(3, FailureKind.Transient).Delay.Should().Be(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public void A_jitter_source_outside_the_unit_interval_cannot_exceed_the_cap()
    {
        WithJitter(7.0).Decide(0, FailureKind.Transient).Delay.Should().Be(TimeSpan.FromMilliseconds(500));
        WithJitter(-1.0).Decide(0, FailureKind.Transient).Delay.Should().Be(TimeSpan.Zero);
    }

    [Fact]
    public void A_huge_attempt_counter_does_not_overflow()
    {
        WithJitter(1.0).Decide(int.MaxValue, FailureKind.Transient).Delay.Should().Be(TimeSpan.FromSeconds(30));
    }

    [Fact]
    public void Retry_after_is_a_floor_when_longer_than_the_backoff()
    {
        var decision = WithJitter(1.0).Decide(0, FailureKind.RateLimited, TimeSpan.FromSeconds(20));

        decision.Delay.Should().Be(TimeSpan.FromSeconds(20));
        decision.NeedsAttention.Should().BeFalse();
    }

    [Fact]
    public void Retry_after_never_shortens_a_longer_backoff()
    {
        WithJitter(1.0).Decide(4, FailureKind.RateLimited, TimeSpan.FromSeconds(1)).Delay.Should().Be(TimeSpan.FromSeconds(8));
    }

    [Fact]
    public void Retry_after_is_ignored_for_transient_failures()
    {
        WithJitter(1.0).Decide(0, FailureKind.Transient, TimeSpan.FromSeconds(20)).Delay.Should().Be(TimeSpan.FromMilliseconds(500));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(5)]
    public void Fatal_failures_wait_the_maximum_and_need_attention_whatever_the_attempt_or_jitter(int attempt)
    {
        var decision = WithJitter(0.0).Decide(attempt, FailureKind.Fatal);

        decision.Delay.Should().Be(TimeSpan.FromSeconds(30));
        decision.NeedsAttention.Should().BeTrue();
    }

    [Theory]
    [InlineData(29.9, 4)]
    [InlineData(30.0, 0)]
    [InlineData(300.0, 0)]
    public void The_attempt_counter_resets_only_after_a_stable_connection(double connectedSeconds, int expected)
    {
        WithJitter(1.0).AttemptAfterSession(4, TimeSpan.FromSeconds(connectedSeconds)).Should().Be(expected);
    }

    [Fact]
    public void A_session_that_never_connected_keeps_the_counter()
    {
        WithJitter(1.0).AttemptAfterSession(4, connectedFor: null).Should().Be(4);
    }
}
