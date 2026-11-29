using System.Net.WebSockets;
using Aggregator.Integrations.Core.Messages;

namespace Aggregator.Integrations.Core;

/// <summary>
/// Protocol of one provider type: how to authenticate, subscribe, answer pings and parse messages.
/// Pure and synchronous (no I/O); the connection loop belongs to Aggregator.Ingestion.
/// The connection calls OpenSession before subscribing. Session state is private to one receive loop. Malformed frames return <see cref="MalformedMessage"/>.
/// </summary>
public interface IProviderProtocol
{
    ProviderCapabilities Capabilities { get; }
    IProviderProtocol OpenSession() => this;
    bool AcceptsBinaryJson => false;

    /// <summary>Headers / sub-protocols / query string needed for the handshake (API key, client id). May also return a modified URI.</summary>
    Uri ConfigureConnection(ClientWebSocketOptions options, Uri baseUri);

    /// <summary>Text frames to send right after connect (subscribe). May be empty.</summary>
    IReadOnlyList<string> CreateSubscribeMessages();

    /// <summary>Parses one complete text frame. <paramref name="receivedAtUtc"/> is stamped into the produced records.</summary>
    ProviderMessage Parse(string text, DateTimeOffset receivedAtUtc);
}
