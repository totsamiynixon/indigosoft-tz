namespace Simulator.Api.Requests;

internal sealed record DuplicatesRequest(double Rate = 0.05, double Seconds = 60);
