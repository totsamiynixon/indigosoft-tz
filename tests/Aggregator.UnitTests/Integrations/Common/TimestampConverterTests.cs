using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts;
using AwesomeAssertions;

namespace Aggregator.UnitTests.Integrations.Common;

public class TimestampConverterTests
{
    private static readonly DateTimeOffset Expected = new(2026, 11, 27, 7, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Unix_seconds_integer_and_fractional()
    {
        var seconds = Expected.ToUnixTimeSeconds();

        TimestampConverter.FromUnixSeconds(seconds).Value.Should().Be(Expected);
        TimestampConverter.FromUnixSeconds(seconds + 0.5m).Value.Should().Be(Expected.AddMilliseconds(500));
    }

    [Fact]
    public void Unix_milliseconds_keep_millisecond_precision() =>
        TimestampConverter.FromUnixMilliseconds(Expected.ToUnixTimeMilliseconds() + 123).Value
            .Should().Be(Expected.AddMilliseconds(123));

    [Theory]
    [InlineData("2026-11-27T10:00:00+03:00")]
    [InlineData("2026-11-27T07:00:00Z")]
    [InlineData("2026-11-27T07:00:00.000Z")]
    [InlineData("2026-11-27T05:00:00-02:00")]
    [InlineData("2026-11-27T12:30:00+05:30")]
    public void Iso_with_offset_converts_to_utc(string text)
    {
        var result = TimestampConverter.FromIso8601(text).Value;

        result.Offset.Should().Be(TimeSpan.Zero);
        result.Should().Be(Expected);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("garbage")]
    [InlineData("2026-11-27T10:00:00")]
    [InlineData("2026-11-27")]
    [InlineData("2026-13-45T10:00:00Z")]
    [InlineData("1999-12-31T23:59:59Z")]
    [InlineData("2100-01-01T00:00:00Z")]
    [InlineData("0001-01-01T00:00:00Z")]
    public void Bad_iso_is_a_failure(string? text) =>
        TimestampConverter.FromIso8601(text).IsSuccess.Should().BeFalse();

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    [InlineData(946_684_799L)]
    [InlineData(4_102_444_800L)]
    [InlineData(long.MaxValue)]
    [InlineData(long.MinValue)]
    public void Absurd_unix_seconds_are_rejected(long seconds)
    {
        var result = TimestampConverter.FromUnixSeconds(seconds);

        result.IsSuccess.Should().BeFalse();
        result.Failure.ReasonCode.Should().Be(RejectReasonCodes.RuleViolation);
    }

    [Fact]
    public void Seconds_and_milliseconds_mixed_up_are_caught()
    {
        var seconds = Expected.ToUnixTimeSeconds();

        TimestampConverter.FromUnixMilliseconds(seconds).IsSuccess.Should().BeFalse();
        TimestampConverter.FromUnixSeconds(seconds * 1000).IsSuccess.Should().BeFalse();
    }

    [Fact]
    public void Boundaries_are_inclusive_lower_exclusive_upper()
    {
        TimestampConverter.FromUnixSeconds(946_684_800L).IsSuccess.Should().BeTrue();
        TimestampConverter.FromUnixSeconds(4_102_444_799L).IsSuccess.Should().BeTrue();
        TimestampConverter.FromUnixSeconds(4_102_444_800L).IsSuccess.Should().BeFalse();
    }
}
