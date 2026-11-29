using System.Net;
using System.Text.Json;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Core.History;

public abstract class RateLimitedHistoryClient(TimeProvider time, ILogger logger, int periodSeconds, int pageCost) : IDisposable
{
    private readonly HttpClient _http = new(new SocketsHttpHandler { AllowAutoRedirect = false, PooledConnectionLifetime = TimeSpan.FromMinutes(5) })
        { Timeout = TimeSpan.FromSeconds(10) };
    protected TimeProvider Time { get; } = time;
    protected abstract HistoryQuotaState QuotaFor(string pair);
    protected virtual TimeSpan MinInterval => TimeSpan.Zero;
    protected virtual Task RefreshAsync(ProviderOptions provider, string pair, HistoryQuotaState quota, CancellationToken ct) => Task.CompletedTask;
    protected virtual int UsedWeight(HttpResponseMessage response) => 0;
    protected virtual DateTimeOffset? BlockEnd(string body) => null;
    protected virtual void Validate(JsonElement root) { }

    public async Task<JsonElement> GetAsync(ProviderOptions provider, string pair, string path, CancellationToken ct)
    {
        var quota = QuotaFor(pair);
        var retry = 0;
        while (true)
        {
            logger.LogDebug("{Provider} {Pair} history waiting_quota", provider.Id, pair);
            await quota.Gate.WaitAsync(ct);
            try
            {
                await RefreshAsync(provider, pair, quota, ct);
                return await SendAsync(provider, pair, quota, path, pageCost, ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested && (ex is TaskCanceledException ||
                ex is HttpRequestException http && (http.StatusCode is null || (int)http.StatusCode >= 500 || (int)http.StatusCode is 418 or 429)))
            {
                var delay = TimeSpan.FromSeconds(Math.Min(30, 1 << Math.Min(5, retry++)));
                Postpone(quota, Time.GetUtcNow() + delay);
                logger.LogWarning("{Provider} {Pair} history waiting_retry until {Until}: {Error}", provider.Id, pair, quota.Next, ex.Message);
            }
            finally { quota.Gate.Release(); }
        }
    }

    protected async Task<JsonElement> SendAsync(ProviderOptions provider, string pair, HistoryQuotaState quota, string path, int cost, CancellationToken ct)
    {
        if (cost > quota.Limit) throw new InvalidDataException("Page weight exceeds the advertised budget.");
        while (true)
        {
            if (quota.Next == DateTimeOffset.MaxValue) throw new HistoryBanException();
            var now = Time.GetUtcNow();
            var window = now.ToUnixTimeSeconds() / periodSeconds;
            if (quota.Window != window)
            {
                quota.Window = window;
                quota.Used = 0;
            }

            if (quota.Used + cost > quota.Limit)
                Postpone(quota, DateTimeOffset.FromUnixTimeSeconds((window + 1) * periodSeconds));
            if (quota.Next <= now) break;
            await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(60000, (quota.Next - now).TotalMilliseconds)), Time, ct);
        }

        quota.Used += cost;
        Postpone(quota, Time.GetUtcNow() + MinInterval);
        logger.LogDebug("{Provider} {Pair} history sent {Path}", provider.Id, pair, path);
        if (Aggregator.Core.LabTrace.Enabled) Aggregator.Core.LabTrace.Write("history.request", new { provider = provider.Id, path });
        using var response = await _http.GetAsync(new Uri(provider.RestUrl!, path), ct);
        if (Aggregator.Core.LabTrace.Enabled)
            Aggregator.Core.LabTrace.Write("history.response", new { provider = provider.Id, path, status = (int)response.StatusCode, payload = await response.Content.ReadAsStringAsync(ct) });
        var received = Time.GetUtcNow();
        var responseWindow = received.ToUnixTimeSeconds() / periodSeconds;
        if (quota.Window != responseWindow)
        {
            quota.Window = responseWindow;
            quota.Used = cost;
        }
        quota.Used = Math.Max(quota.Used, UsedWeight(response));
        // The HTTP Date belongs to the server's fixed window. Near a boundary the
        // send and receipt may be in different windows or the local clock may be fast.
        if (quota.Limit - quota.Used < cost && response.Headers.Date is { } serverTime)
            Postpone(quota, received.AddSeconds(periodSeconds - serverTime.ToUnixTimeSeconds() % periodSeconds));

        if (!response.IsSuccessStatusCode)
        {
            var now = Time.GetUtcNow();
            var retry = response.Headers.RetryAfter;
            DateTimeOffset? until = retry?.Date ?? (retry?.Delta is { } delta ? now + delta : (DateTimeOffset?)null);
            if ((int)response.StatusCode == 418 && until is null)
            {
                // An unadvertised ban has no safe automatic expiry.
                var body = await response.Content.ReadAsStringAsync(ct);
                until = BlockEnd(body) ?? DateTimeOffset.MaxValue;
            }
            if (until.HasValue) Postpone(quota, until.Value);
            if (quota.Next == DateTimeOffset.MaxValue) throw new HistoryBanException();
            response.EnsureSuccessStatusCode();
        }

        using var document = JsonDocument.Parse(await response.Content.ReadAsStreamAsync(ct));
        var root = document.RootElement;
        Validate(root);
        return root.Clone();
    }

    private static void Postpone(HistoryQuotaState quota, DateTimeOffset until)
    {
        if (until > quota.Next) quota.Next = until;
    }

    public void Dispose() => _http.Dispose();
}
