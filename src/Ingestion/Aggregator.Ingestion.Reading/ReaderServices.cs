using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Reading.Connections;
using Aggregator.Modules.Ticks.Contracts.Queries;

namespace Aggregator.Ingestion.Reading;

/// <summary>Everything the readers of all providers share.</summary>
internal sealed record ReaderServices(
    IWebSocketConnector Connector,
    IIngestionQueue Queue,
    ITickQueries Ticks,
    IDiskRecovery Recovery,
    ReadingOptions Reading,
    ReconnectPolicy Policy,
    TimeProvider Time);
