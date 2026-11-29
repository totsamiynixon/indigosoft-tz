namespace Simulator.Api.Requests;

// JSON bodies of the control API (camelCase on the wire). Every field has a default, so an empty body is valid.

internal sealed record DisconnectRequest(string Mode = "close", int Code = 1001);
