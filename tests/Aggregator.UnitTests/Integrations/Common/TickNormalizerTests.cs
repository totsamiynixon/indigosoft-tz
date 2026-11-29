using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.UnitTests.Integrations.Common;

public sealed class TickNormalizerTests
{
    private static readonly DateTimeOffset TradedAt = DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_123);
    private static readonly DateTimeOffset ReceivedAt = TradedAt.AddMilliseconds(85);

    [Fact]
    public void Canonical_trade_keeps_source_identity_decimals_and_execution_time()
    {
        var normalized = TickNormalizer.Normalize("alpha", "7:BTCUSDT:42", " btcusdt ", 65000.12345678m,
            0.00001234m, TimestampConverter.FromUnixMilliseconds(TradedAt.ToUnixTimeMilliseconds()), ReceivedAt);

        Assert.Equal(new TickRecord("alpha", "7:BTCUSDT:42", "BTCUSDT", 65000.12345678m, 0.00001234m,
            TradedAt, ReceivedAt), normalized.Value);
    }

    [Theory]
    [InlineData(" ", 10, 1, RejectReasonCodes.SchemaViolation)]
    [InlineData("BTCUSDT", 0, 1, RejectReasonCodes.RuleViolation)]
    [InlineData("BTCUSDT", 10, -1, RejectReasonCodes.RuleViolation)]
    public void Invalid_market_fields_produce_a_quarantine_reason(string ticker, int price, int volume, string reason)
    {
        var normalized = TickNormalizer.Normalize("alpha", "42", ticker, price, volume,
            ParseResult<DateTimeOffset>.Ok(TradedAt), ReceivedAt);

        Assert.False(normalized.IsSuccess);
        Assert.Equal(reason, normalized.Failure.ReasonCode);
    }
}
