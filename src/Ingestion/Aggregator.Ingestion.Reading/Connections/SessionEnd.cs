using System.Net.WebSockets;

namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>How a session ended without an error: the server (or this side, after an oversized message) closed the socket.</summary>
internal sealed record SessionEnd(WebSocketCloseStatus? CloseStatus, string? Description);
