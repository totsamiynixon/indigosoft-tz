using System.Net.WebSockets;

namespace Simulator;

/// <summary>Source-generated log messages. Nothing here runs per record: only per connection, per fault and per lifecycle event.</summary>
internal static partial class SimulatorLog
{
    [LoggerMessage(EventId = 1, Level = LogLevel.Information,
        Message = "Simulator {ProviderId} ({ProviderType}) generating {Rate} records/s, retention {Retention}")]
    public static partial void Started(this ILogger logger, string providerId, string providerType, double rate, int retention);

    [LoggerMessage(EventId = 2, Level = LogLevel.Information, Message = "Provider restarted: market history cleared")]
    public static partial void ProviderRestarted(this ILogger logger);

    [LoggerMessage(EventId = 3, Level = LogLevel.Information, Message = "Host is stopping: closing {Clients} client(s) and refusing new ones")]
    public static partial void ClosingForShutdown(this ILogger logger, int clients);

    [LoggerMessage(EventId = 4, Level = LogLevel.Warning,
        Message = "{ProviderId}: cannot persist trade number reservation; retrying in {Delay}")]
    public static partial void ReservationFailed(this ILogger logger, string providerId, TimeSpan delay, Exception exception);

    [LoggerMessage(EventId = 10, Level = LogLevel.Information, Message = "Client {SessionId} connected")]
    public static partial void ClientConnected(this ILogger logger, long sessionId);

    [LoggerMessage(EventId = 11, Level = LogLevel.Information, Message = "Client {SessionId} subscribed: {SnapshotFrames} snapshot frame(s)")]
    public static partial void ClientSubscribed(this ILogger logger, long sessionId, int snapshotFrames);

    [LoggerMessage(EventId = 12, Level = LogLevel.Information, Message = "Client {SessionId} is closed: {CloseStatus} \"{Description}\" (abort: {Abort})")]
    public static partial void ClientClosing(this ILogger logger, long sessionId, WebSocketCloseStatus closeStatus, string description, bool abort);

    [LoggerMessage(EventId = 13, Level = LogLevel.Debug, Message = "Client {SessionId}: the connection broke")]
    public static partial void ClientConnectionLost(this ILogger logger, long sessionId, Exception exception);

    [LoggerMessage(EventId = 14, Level = LogLevel.Debug, Message = "Client {SessionId}: ignored a message of {Length} byte(s) that is not a command of this protocol")]
    public static partial void ClientMessageIgnored(this ILogger logger, long sessionId, int length);

    [LoggerMessage(EventId = 15, Level = LogLevel.Debug, Message = "Refused {Path} with HTTP {Status}")]
    public static partial void HandshakeRefused(this ILogger logger, PathString path, int status);

    [LoggerMessage(EventId = 20, Level = LogLevel.Information, Message = "Fault injected: {Fault} {Details}")]
    public static partial void FaultInjected(this ILogger logger, string fault, string details);

    [LoggerMessage(EventId = 21, Level = LogLevel.Warning, Message = "Chaos: injecting {Fault}")]
    public static partial void ChaosInjecting(this ILogger logger, string fault);
}
