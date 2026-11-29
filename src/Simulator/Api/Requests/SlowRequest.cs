namespace Simulator.Api.Requests;

internal sealed record SlowRequest(int DelayMs = 500, double Seconds = 30);
