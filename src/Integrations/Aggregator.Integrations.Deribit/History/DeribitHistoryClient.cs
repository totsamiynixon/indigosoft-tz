using System.Net;
using System.Text.Json;
using Aggregator.Integrations.Core;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Deribit.History;

internal sealed class DeribitHistoryClient(TimeProvider time, ILogger<DeribitHistoryClient> logger) : IDisposable
{
    private readonly Lock _deribitGate = new();
    private readonly DeribitRequestCredits _deribitCredits = new(time);
    private DateTimeOffset _deribitRetryAt;
    private readonly HttpClient _http = new(new SocketsHttpHandler { AllowAutoRedirect = false, PooledConnectionLifetime = TimeSpan.FromMinutes(5) })
        { Timeout = TimeSpan.FromSeconds(10) };

    // One attempt per scheduling decision. The credit lock covers admission only, so a slow page
    // cannot occupy the quota gate while another independent range is ready to send.
    public async Task<JsonElement> GetAsync(ProviderOptions provider, string path, CancellationToken ct)
    {
        while (true)
        {
            TimeSpan wait;
            lock (_deribitGate)
            {
                wait = _deribitRetryAt - time.GetUtcNow();
                if (wait <= TimeSpan.Zero) wait = _deribitCredits.TryTake();
            }
            if (wait <= TimeSpan.Zero) break;
            logger.LogDebug("{Provider} history waiting_quota", provider.Id);
            await Task.Delay(wait > TimeSpan.FromSeconds(30) ? TimeSpan.FromSeconds(30) : wait, time, ct);
        }

        logger.LogDebug("{Provider} history sent {Path}", provider.Id, path);
        if (Aggregator.Core.LabTrace.Enabled) Aggregator.Core.LabTrace.Write("history.request", new { provider = provider.Id, path });
        using var response = await _http.GetAsync(new Uri(provider.RestUrl!, path), ct);
        if (Aggregator.Core.LabTrace.Enabled)
            Aggregator.Core.LabTrace.Write("history.response", new { provider = provider.Id, path, status = (int)response.StatusCode, payload = await response.Content.ReadAsStringAsync(ct) });
        if (!response.IsSuccessStatusCode)
        {
            var retry = response.Headers.RetryAfter;
            var until = retry?.Date ?? time.GetUtcNow() + (retry?.Delta ?? TimeSpan.Zero);
            if (response.StatusCode == HttpStatusCode.TooManyRequests)
                until = until > time.GetUtcNow() ? until : time.GetUtcNow().AddSeconds(1);
            if (until > time.GetUtcNow()) DelayDeribit(until);
            if (response.StatusCode != HttpStatusCode.BadRequest) response.EnsureSuccessStatusCode();
        }
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStreamAsync(ct));
        try { ThrowIfDeribitError(doc.RootElement); }
        catch (HttpRequestException ex) when (ex.StatusCode == HttpStatusCode.TooManyRequests)
        {
            DelayDeribit(time.GetUtcNow().AddSeconds(1));
            throw;
        }
        response.EnsureSuccessStatusCode();
        return doc.RootElement.GetProperty("result").Clone();
    }

    private void DelayDeribit(DateTimeOffset until)
    {
        lock (_deribitGate) if (_deribitRetryAt < until) _deribitRetryAt = until;
    }

    private static void ThrowIfDeribitError(JsonElement response)
    {
        if (!response.TryGetProperty("error", out var error)) return;
        if (error.GetProperty("code").GetInt32() == 10028)
            throw new HttpRequestException("Deribit too_many_requests", null, HttpStatusCode.TooManyRequests);
        throw new InvalidDataException(error.GetRawText());
    }

    public void Dispose() => _http.Dispose();
}
