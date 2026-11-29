using System.Net.WebSockets;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

/// <summary>One scripted answer to a connect attempt.</summary>
internal delegate Task<WebSocket> ConnectStep(CancellationToken cancellationToken);
