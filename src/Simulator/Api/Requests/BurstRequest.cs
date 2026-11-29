namespace Simulator.Api.Requests;

internal sealed record BurstRequest(double Multiplier = 10, double Seconds = 10);
