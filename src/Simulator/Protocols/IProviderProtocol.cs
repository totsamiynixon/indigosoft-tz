using Simulator.Model;

namespace Simulator.Protocols;

internal interface IProviderProtocol
{
    string WebSocketPath { get; }
    string[] Markets { get; }
    Frame? Heartbeat { get; }
    Frame SchemaViolation { get; }
    Subscription? Parse(ReadOnlySpan<byte> message);
    Frame? Acknowledge(Subscription request);
    IReadOnlyList<Frame> Snapshot(string pair, IReadOnlyList<MarketTick> history);
    Frame Live(MarketTick record);
}
