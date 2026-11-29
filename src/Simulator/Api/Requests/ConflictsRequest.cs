namespace Simulator.Api.Requests;

internal sealed record ConflictsRequest(double Rate = 0.01, double Seconds = 60);
