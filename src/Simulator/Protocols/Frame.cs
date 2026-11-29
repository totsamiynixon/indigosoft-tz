namespace Simulator.Protocols;

internal readonly record struct Frame(byte[] Payload, bool IsBinary = false);
