using System.Net.WebSockets;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

/// <summary>
/// A text protocol for the fake sockets: "tick tradeId [epoch|- seq|- [price]]", "hb", "ping", "bad", "notice", "fatal" and
/// "boom" (the parser throws, which a real protocol must never do).
/// </summary>
internal sealed class TestProtocol(string providerId, bool hasSequence = true, bool hasBackfill = false) : IProviderProtocol
{
    public ProviderCapabilities Capabilities => new(hasSequence, hasBackfill, SnapshotOnSubscribe: true);

    public Uri ConfigureConnection(ClientWebSocketOptions options, Uri baseUri) => baseUri;

    public IReadOnlyList<string> CreateSubscribeMessages() => ["sub"];

    public ProviderMessage Parse(string text, DateTimeOffset receivedAtUtc)
    {
        var parts = text.Split(' ');
        switch (parts[0])
        {
            case "tick":
                var sequenced = parts.Length > 3 && parts[2] != "-";
                var epoch = sequenced ? long.Parse(parts[2]) : (long?)null;
                var seq = sequenced ? long.Parse(parts[3]) : (long?)null;
                var price = parts.Length > 4 ? decimal.Parse(parts[4]) : 1.5m;
                return new RecordsMessage([new ParsedItem(epoch, seq, ReadKit.Record(providerId, parts[1], price, receivedAtUtc), null)]);
            case "hb":
                return new HeartbeatMessage();
            case "ping":
                return new PingMessage("pong");
            case "notice":
                return new ServerNoticeMessage("maintenance", "soon", Fatal: false);
            case "fatal":
                return new ServerNoticeMessage("bad_key", "key revoked", Fatal: true);
            case "boom":
                throw new InvalidOperationException("parser bug");
            default:
                return new MalformedMessage("not understood", RejectReasonCodes.SchemaViolation, text);
        }
    }
}
