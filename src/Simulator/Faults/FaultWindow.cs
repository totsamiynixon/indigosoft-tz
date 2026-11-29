namespace Simulator.Faults;

internal sealed record FaultWindow<T>(T Value, CancellationTokenSource Lifetime);
