using System.Net.WebSockets;
using Aggregator.Integrations.Core;

namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>Seam between the reader and the network: tests and proxies replace it.</summary>
public interface IWebSocketConnector
{
    /// <summary>Opens a connected socket (handshake done). Throws <see cref="ProviderConnectException"/> when the connection could not be established.</summary>
    Task<WebSocket> ConnectAsync(ProviderOptions options, IProviderProtocol protocol, CancellationToken cancellationToken);
}
