using System.Net.WebSockets;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

internal sealed record DataFrame(WebSocketMessageType Type, byte[] Data, bool EndOfMessage) : Inbound;
