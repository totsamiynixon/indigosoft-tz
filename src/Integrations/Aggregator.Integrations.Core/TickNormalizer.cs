using System.Globalization;
using Aggregator.Core;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Core;

public static class TickNormalizer
{
    public static string TradeKey(string pair, long id) =>
        string.Create(CultureInfo.InvariantCulture, $"{pair.Length}:{pair}:{id}");

    public static bool TryReadDecimal(string? text, out decimal value) =>
        decimal.TryParse(text, NumberStyles.AllowDecimalPoint | NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out value);

    public static ParseResult<TickRecord> Normalize(string source, string tradeId, string? ticker, decimal price,
        decimal volume, ParseResult<DateTimeOffset> timestamp, DateTimeOffset receivedAt)
    {
        if (!timestamp.TryGetValue(out var time, out var failure))
        {
            return ParseResult<TickRecord>.Fail(failure.ReasonCode, failure.Reason);
        }

        if (string.IsNullOrWhiteSpace(ticker) || ticker.Length > 32)
        {
            return ParseResult<TickRecord>.SchemaViolation("Ticker must contain 1 to 32 characters.");
        }

        var symbol = ticker.Trim().ToUpperInvariant();
        var record = new TickRecord(source, tradeId, symbol, price, volume, time, receivedAt);
        return TradeValues.Validate(record.TradeId, record.Ticker, record.Price, record.Volume, record.TimestampUtc, receivedAt) is { } violation
            ? ParseResult<TickRecord>.Fail(violation.Code, violation.Message)
            : ParseResult<TickRecord>.Ok(record);
    }
}
