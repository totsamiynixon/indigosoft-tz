namespace Simulator.Api.Requests;

internal sealed record RateLimitRequest(double Seconds = 10, int RetryAfterSeconds = 2);
