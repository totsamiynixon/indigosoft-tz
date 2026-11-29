using System.Net.WebSockets;

namespace Simulator.Streaming;

/// <summary>How and why the server ends a connection. <see cref="Abort"/> drops the TCP connection without a close frame.</summary>
internal sealed record CloseRequest(WebSocketCloseStatus Status, string Description, bool Abort = false)
{
    /// <summary>The client left (or its socket broke); the server just completes the handshake.</summary>
    public static CloseRequest ClientClosed { get; } = new(WebSocketCloseStatus.NormalClosure, "bye");

    public static CloseRequest SlowConsumer { get; } = new(WebSocketCloseStatus.PolicyViolation, "slow consumer");

    public static CloseRequest PongMissing { get; } = new(WebSocketCloseStatus.PolicyViolation, "pong missing");

    public static CloseRequest MaxLifetime { get; } = new(WebSocketCloseStatus.EndpointUnavailable, "max connection lifetime");

    public static CloseRequest MessageTooBig { get; } = new(WebSocketCloseStatus.MessageTooBig, "client message too big");

    public static CloseRequest ProviderRestart { get; } = new(WebSocketCloseStatus.EndpointUnavailable, "provider restart");

    public static CloseRequest ServerStopping { get; } = new(WebSocketCloseStatus.EndpointUnavailable, "server stopping");
}
