using System.Globalization;
using System.Text.Json;
using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Alpha.History;

internal sealed class BinanceHistoryClient(TimeProvider time, ILogger<BinanceHistoryClient> logger)
    : RateLimitedHistoryClient(time, logger, periodSeconds: 60, pageCost: 25)
{
    private readonly HistoryQuotaState _quota = new(6000);
    private DateTimeOffset _refreshAt;
    protected override HistoryQuotaState QuotaFor(string pair) => _quota;

    protected override async Task RefreshAsync(ProviderOptions provider, string pair, HistoryQuotaState quota, CancellationToken ct)
    {
        if (Time.GetUtcNow() < _refreshAt) return;
        var info = await SendAsync(provider, pair, quota, "/api/v3/exchangeInfo", 20, ct);
        var minute = info.GetProperty("rateLimits").EnumerateArray().First(x =>
            x.GetProperty("rateLimitType").GetString() == "REQUEST_WEIGHT" &&
            x.GetProperty("interval").GetString() == "MINUTE" && x.GetProperty("intervalNum").GetInt32() == 1);
        quota.Limit = minute.GetProperty("limit").GetInt32();
        _refreshAt = Time.GetUtcNow().AddHours(1);
    }

    protected override int UsedWeight(HttpResponseMessage response) =>
        response.Headers.TryGetValues("X-MBX-USED-WEIGHT-1M", out var usage) && int.TryParse(usage.FirstOrDefault(), out var weight) ? weight : 0;

    protected override DateTimeOffset? BlockEnd(string body)
    {
        // Binance may include "IP banned until <unix milliseconds>" in the body.
        var match = System.Text.RegularExpressions.Regex.Match(body, @"\buntil\s+(\d{13})\b", System.Text.RegularExpressions.RegexOptions.IgnoreCase);
        return match.Success && long.TryParse(match.Groups[1].Value, CultureInfo.InvariantCulture, out var ms)
            ? DateTimeOffset.FromUnixTimeMilliseconds(ms) : null;
    }
}
