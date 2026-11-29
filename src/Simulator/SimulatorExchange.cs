using Simulator.Protocols;

namespace Simulator;

internal sealed record SimulatorExchange(IProviderProtocol Protocol, Action<IEndpointRouteBuilder, IProviderProtocol> MapHistory);
