using Aggregator.Integrations.Core.History;
using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Reading.Connections;
using Aggregator.Ingestion.Reading;
using Aggregator.Integrations.Core;
using Aggregator.UnitTests.Ingestion.Reading.Fakes;
using Microsoft.Extensions.Logging.Testing;

namespace Aggregator.UnitTests.Ingestion.Reading;

/// <summary>Everything a provider reader needs, faked, with deterministic jitter (full backoff by default).</summary>
internal sealed class ReaderRig
{
    public ReaderRig(int queueCapacity = 1000, Action<ReadingOptions>? configure = null)
    {
        Ingestion = new ReadingOptions
        {
            ReconnectBaseDelay = TimeSpan.FromMilliseconds(500),
            ReconnectMaxDelay = TimeSpan.FromSeconds(30),
            StableConnectionThreshold = TimeSpan.FromSeconds(30),
            BackfillLiveBufferCapacity = 100,
        };
        configure?.Invoke(Ingestion);
        Queue = new FakeIngestionQueue(queueCapacity);
        Policy = new ReconnectPolicy(Ingestion, () => 1.0);
    }

    public TrackingTimeProvider Time { get; } = new();

    public FakeConnector Connector { get; } = new();

    public FakeIngestionQueue Queue { get; }

    public FakeTickQueries Ticks { get; } = new();

    public FakeLogger Log { get; } = new();

    public ReadingOptions Ingestion { get; }

    public ReconnectPolicy Policy { get; }

    public ReaderServices Services => new(Connector, Queue, Ticks, NSubstitute.Substitute.For<IDiskRecovery>(), Ingestion, Policy, Time);

    public RunningReader Start(ProviderOptions options, IProviderProtocol protocol, IBackfillClient? backfill = null, IHistoryIntegration? history = null) =>
        new RunningReader(new ProviderReader(options, protocol, backfill, Services, Log, history)).Start();
}
