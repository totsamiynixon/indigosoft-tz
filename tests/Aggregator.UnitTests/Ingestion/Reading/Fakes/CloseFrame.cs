using System.Net.WebSockets;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

internal sealed record CloseFrame(WebSocketCloseStatus Status, string? Description) : Inbound;
