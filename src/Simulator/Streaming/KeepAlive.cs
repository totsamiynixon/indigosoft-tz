using Microsoft.Extensions.Options;
using Simulator.Protocols;

namespace Simulator.Streaming;

internal sealed class KeepAlive(IProviderProtocol protocol, IOptions<SimulatorOptions> options, TimeProvider time)
{
    private readonly SimulatorOptions _options = options.Value;

    public void Run(ClientSession session, long now)
    {
        if (_options.MaxConnectionLifetime is { } lifetime && time.GetElapsedTime(session.ConnectedAt, now) >= lifetime)
        {
            session.Kick(CloseRequest.MaxLifetime);
            return;
        }

        if (!session.Subscribed)
        {
            return;
        }

        if (protocol.Heartbeat is { } heartbeat && time.GetElapsedTime(session.LastSentAt, now) >= _options.HeartbeatInterval)
        {
            session.Send(heartbeat, now);
        }
    }

}
