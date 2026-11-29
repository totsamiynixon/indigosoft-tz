using System.Globalization;
using System.IO.Hashing;
using System.Text;

namespace Aggregator.Core;

/// <summary>Canonical market values used at ingestion and persistence boundaries.</summary>
public static class TradeValues
{
    public const string Invalid = "rule_violation";
    public const string FutureTimestamp = "future_timestamp";

    public static RuleViolation? Validate(string tradeId, string ticker, decimal price, decimal volume,
        DateTimeOffset tradedAt, DateTimeOffset now)
    {
        if (string.IsNullOrWhiteSpace(tradeId) || tradeId.Length > 160 || tradeId.Contains('\0'))
            return new(Invalid, "Invalid trade identifier.");
        if (string.IsNullOrWhiteSpace(ticker) || ticker.Length > 32 || ticker.Contains('\0'))
            return new(Invalid, "Invalid ticker.");
        if (price <= 0 || volume <= 0)
            return new(Invalid, "Price and volume must be positive.");
        return tradedAt > now.AddMinutes(5) ? new(FutureTimestamp, "Trade time exceeds the five-minute clock tolerance.") : null;
    }

    public static long ContentHash(string ticker, decimal price, decimal volume, DateTimeOffset timestamp, long? tradeSequence = null)
    {
        var content = string.Create(CultureInfo.InvariantCulture, $"{ticker.Length}:{ticker}:{price:G29}:{volume:G29}:{timestamp.UtcTicks}");
        if (tradeSequence.HasValue) content += ":" + tradeSequence.Value.ToString(CultureInfo.InvariantCulture);
        return unchecked((long)XxHash64.HashToUInt64(Encoding.UTF8.GetBytes(content)));
    }
}
