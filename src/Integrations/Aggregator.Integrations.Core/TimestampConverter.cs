using System.Globalization;

namespace Aggregator.Integrations.Core;

/// <summary>
/// Converts provider timestamps to UTC. Only 2000-01-01 (inclusive) to 2100-01-01 (exclusive) is accepted: wide enough for any real
/// trade, tight enough to catch zero, garbage and seconds mixed up with milliseconds.
/// </summary>
public static class TimestampConverter
{
    private static readonly DateTimeOffset Earliest = new(2000, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset Latest = new(2100, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly decimal EarliestUnixSeconds = Earliest.ToUnixTimeSeconds();
    private static readonly decimal LatestUnixSeconds = Latest.ToUnixTimeSeconds();

    // An offset or Z is mandatory: a timestamp without one is ambiguous and would be read in the server's time zone.
    private static readonly string[] Iso8601Formats =
    [
        "yyyy-MM-dd'T'HH:mm:ss.FFFFFFFzzz",
        "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'",
    ];

    /// <summary>
    /// Unix time in seconds, whole or fractional (to 100 ns). Read JSON numbers straight into <see cref="decimal"/>, never through
    /// <see cref="double"/>: an integer converts implicitly.
    /// </summary>
    public static ParseResult<DateTimeOffset> FromUnixSeconds(decimal seconds) =>
        seconds < EarliestUnixSeconds || seconds >= LatestUnixSeconds
            ? OutOfRange()
            : ParseResult<DateTimeOffset>.Ok(DateTimeOffset.UnixEpoch.AddTicks((long)(seconds * TimeSpan.TicksPerSecond)));

    public static ParseResult<DateTimeOffset> FromUnixMilliseconds(long milliseconds) => FromUnixSeconds(milliseconds / 1000m);

    /// <summary>ISO-8601 such as "2026-11-27T10:00:00+03:00" or "...Z" (optionally with up to seven fractional digits).</summary>
    public static ParseResult<DateTimeOffset> FromIso8601(string? text)
    {
        if (!DateTimeOffset.TryParseExact(
                text, Iso8601Formats, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var utc))
        {
            return ParseResult<DateTimeOffset>.SchemaViolation("timestamp is not ISO-8601 with an offset or Z");
        }

        return utc < Earliest || utc >= Latest ? OutOfRange() : ParseResult<DateTimeOffset>.Ok(utc);
    }

    private static ParseResult<DateTimeOffset> OutOfRange() => ParseResult<DateTimeOffset>.RuleViolation("timestamp is out of the supported range");
}
