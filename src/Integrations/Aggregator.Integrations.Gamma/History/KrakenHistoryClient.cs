using System.Collections.Concurrent;
using System.Net;
using System.Text.Json;
using Aggregator.Integrations.Core.History;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Gamma.History;

internal sealed class KrakenHistoryClient(TimeProvider time, ILogger<KrakenHistoryClient> logger)
    : RateLimitedHistoryClient(time, logger, periodSeconds: 1, pageCost: 1)
{
    private readonly ConcurrentDictionary<string, HistoryQuotaState> _pairs = new();
    protected override HistoryQuotaState QuotaFor(string pair) => _pairs.GetOrAdd(pair, _ => new(1));
    protected override TimeSpan MinInterval => TimeSpan.FromSeconds(1);

    protected override void Validate(JsonElement root)
    {
        if (root.GetProperty("error").GetArrayLength() == 0) return;
        var message = root.GetProperty("error").GetRawText();
        if (message.Contains("rate limit", StringComparison.OrdinalIgnoreCase) ||
            message.Contains("throttled", StringComparison.OrdinalIgnoreCase) ||
            message.Contains("service:unavailable", StringComparison.OrdinalIgnoreCase))
            throw new HttpRequestException(message, null, HttpStatusCode.ServiceUnavailable);
        throw new InvalidDataException(message);
    }
}
