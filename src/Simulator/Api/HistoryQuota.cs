using System.Globalization;
using Aggregator.Integrations.Deribit.History;
using Simulator.Api.Requests;

namespace Simulator.Api;

// Models only requests reaching this simulator, keyed by the peer address observed by Kestrel.
internal sealed class HistoryQuota(TimeProvider clock)
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, (long Window, int Used, DateTimeOffset Next)> _usage = new();
    private readonly Dictionary<string, DeribitRequestCredits> _credits = new();
    private readonly Dictionary<string, DeribitRequestCredits> _subscriptions = new();
    private int _fault;
    private DateTimeOffset _until;

    public IResult Inject(HistoryFault fault)
    {
        if (fault.Status is not (418 or 429 or 503) || fault.Seconds is < 0 or > 86400)
            return Results.BadRequest();
        lock (_gate)
        {
            _fault = fault.Status;
            _until = clock.GetUtcNow().AddSeconds(fault.Seconds);
        }
        return Results.Ok();
    }

    public void Reset()
    {
        lock (_gate) _until = default;
    }

    public IResult? Binance(HttpContext context, int cost) =>
        Admit(context, "", cost, 6000, 60, false, used =>
            context.Response.Headers["X-MBX-USED-WEIGHT-1M"] = used.ToString(CultureInfo.InvariantCulture));

    public IResult? Deribit(HttpContext context)
    {
        lock (_gate)
        {
            var now = clock.GetUtcNow();
            if (now < _until) return Delay(context, _fault, (_until - now).TotalSeconds);
            var key = context.Connection.RemoteIpAddress?.ToString() ?? "local";
            if (!_credits.TryGetValue(key, out var bucket)) _credits[key] = bucket = new(clock);
            return bucket.TryTake() > TimeSpan.Zero
                ? Results.Ok(new { jsonrpc = "2.0", error = new { code = 10028, message = "too_many_requests" } }) : null;
        }
    }

    public bool AdmitDeribitSubscription(string peer)
    {
        lock (_gate)
        {
            if (!_subscriptions.TryGetValue(peer, out var bucket))
                _subscriptions[peer] = bucket = new(clock, 30_000, 3_000);
            return bucket.TryTake() == TimeSpan.Zero;
        }
    }

    public IResult? Kraken(HttpContext context, string pair) => Admit(context, "/" + pair, 1, 1, 1, true);

    private IResult? Admit(HttpContext context, string scope, int cost, int limit, int seconds, bool spaceRequests,
        Action<int>? report = null)
    {
        lock (_gate)
        {
            var now = clock.GetUtcNow();
            if (now < _until) return Delay(context, _fault, (_until - now).TotalSeconds);
            var key = context.Connection.RemoteIpAddress + scope;
            var window = now.ToUnixTimeSeconds() / seconds;
            var prev = _usage.GetValueOrDefault(key);
            var used = prev.Window == window ? prev.Used : 0;
            if (prev.Next > now) return Delay(context, 429, (prev.Next - now).TotalSeconds);
            if (used + cost > limit) return Delay(context, 429, (window + 1) * seconds - now.ToUnixTimeSeconds());
            used += cost;
            _usage[key] = (window, used, spaceRequests ? now.AddSeconds(seconds) : now);
            report?.Invoke(used);
            return null;
        }
    }

    private static IResult Delay(HttpContext context, int status, double seconds)
    {
        context.Response.Headers.RetryAfter = Math.Max(1, Math.Ceiling(seconds)).ToString(CultureInfo.InvariantCulture);
        return Results.StatusCode(status);
    }
}
