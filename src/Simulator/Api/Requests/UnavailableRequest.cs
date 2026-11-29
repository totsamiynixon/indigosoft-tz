namespace Simulator.Api.Requests;

internal sealed record UnavailableRequest(double Seconds = 10, int Status = 503);
