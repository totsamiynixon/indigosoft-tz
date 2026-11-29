using System.Net.WebSockets;
using Simulator.Api.Requests;
using Simulator.Faults;
using Simulator.Streaming;

namespace Simulator.Api;

/// <summary>
/// The fault control API. Every fault is a POST with a JSON body (an empty body means the defaults); nothing is read from the
/// query string. A bad value answers 400 and changes nothing.
/// </summary>
internal static class FaultEndpoints
{
    private const double MaxSeconds = 86_400;

    public static void MapFaults(this IEndpointRouteBuilder app)
    {
        var faults = app.MapGroup("/faults");

        faults.MapPost("/history", (HistoryFault fault, HistoryQuota quota) => quota.Inject(fault));
        faults.MapPost("/disconnect", (DisconnectRequest? body, FaultInjector injector) =>
        {
            var request = body ?? new DisconnectRequest();
            return Run(
                Check(request.Mode is "close" or "abort", "mode must be close or abort")
                ?? Check(IsSendableCloseCode(request.Code), "code must be 1000-1003, 1007-1014 or 3000-4999"),
                () => injector.Disconnect(new CloseRequest((WebSocketCloseStatus)request.Code, "fault: disconnect", Abort: request.Mode == "abort")));
        });

        faults.MapPost("/stall", (StallRequest? body, FaultInjector injector) =>
        {
            var request = body ?? new StallRequest();
            return Run(CheckSeconds(request.Seconds), () => injector.Stall(TimeSpan.FromSeconds(request.Seconds)));
        });

        faults.MapPost("/slow", (SlowRequest? body, FaultInjector injector) =>
        {
            var request = body ?? new SlowRequest();
            return Run(
                Check(request.DelayMs is >= 0 and <= 60_000, "delayMs must be within 0..60000") ?? CheckSeconds(request.Seconds),
                () => injector.Slow(TimeSpan.FromMilliseconds(request.DelayMs), TimeSpan.FromSeconds(request.Seconds)));
        });

        faults.MapPost("/duplicates", (DuplicatesRequest? body, FaultInjector injector) =>
        {
            var request = body ?? new DuplicatesRequest();
            return Run(CheckRate(request.Rate) ?? CheckSeconds(request.Seconds), () => injector.Duplicates(request.Rate, TimeSpan.FromSeconds(request.Seconds)));
        });

        faults.MapPost("/conflicts", (ConflictsRequest? body, FaultInjector injector) =>
        {
            var request = body ?? new ConflictsRequest();
            return Run(CheckRate(request.Rate) ?? CheckSeconds(request.Seconds), () => injector.Conflicts(request.Rate, TimeSpan.FromSeconds(request.Seconds)));
        });

        faults.MapPost("/burst", (BurstRequest? body, FaultInjector injector) =>
        {
            var request = body ?? new BurstRequest();
            return Run(
                Check(request.Multiplier is >= 1 and <= 100, "multiplier must be within 1..100") ?? CheckSeconds(request.Seconds),
                () => injector.Burst(request.Multiplier, TimeSpan.FromSeconds(request.Seconds)));
        });

        faults.MapPost("/malformed", (MalformedRequest? body, FaultInjector injector) =>
        {
            var request = body ?? new MalformedRequest();
            return Run(Check(request.Count is >= 1 and <= 1_000, "count must be within 1..1000"), () => injector.Malformed(request.Count));
        });

        faults.MapPost("/unavailable", (UnavailableRequest? body, FaultInjector injector) =>
        {
            var request = body ?? new UnavailableRequest();
            return Run(
                Check(request.Status is >= 400 and <= 599, "status must be within 400..599") ?? CheckSeconds(request.Seconds),
                () => injector.Unavailable(request.Status, TimeSpan.FromSeconds(request.Seconds)));
        });

        faults.MapPost("/rate-limit", (RateLimitRequest? body, FaultInjector injector) =>
        {
            var request = body ?? new RateLimitRequest();
            return Run(
                Check(request.RetryAfterSeconds is >= 0 and <= 3_600, "retryAfterSeconds must be within 0..3600") ?? CheckSeconds(request.Seconds),
                () => injector.RateLimit(request.RetryAfterSeconds, TimeSpan.FromSeconds(request.Seconds)));
        });

        faults.MapPost("/restart", (FaultInjector injector) => Run(null, injector.Restart));
        faults.MapPost("/reset", (FaultInjector injector, HistoryQuota history) =>
        {
            history.Reset();
            return Run(null, injector.Reset);
        });
    }

    /// <summary>The close codes RFC 6455 and the IANA registry allow a server to send.</summary>
    private static bool IsSendableCloseCode(int code) => code is (>= 1000 and <= 1003) or (>= 1007 and <= 1014) or (>= 3000 and <= 4999);

    private static string? Check(bool valid, string error) => valid ? null : error;

    private static string? CheckSeconds(double seconds) => Check(seconds is > 0 and <= MaxSeconds, $"seconds must be greater than 0 and at most {MaxSeconds}");

    private static string? CheckRate(double rate) => Check(rate is >= 0 and <= 1, "rate must be within 0..1");

    private static IResult Run(string? error, Action inject)
    {
        if (error is not null)
        {
            return Results.BadRequest(new { error });
        }

        inject();
        return Results.Ok();
    }
}
