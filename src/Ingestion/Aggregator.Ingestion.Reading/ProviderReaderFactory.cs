using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Reading;

/// <summary>Builds the reader of a configured provider from its integration.</summary>
internal sealed class ProviderReaderFactory(
    ProviderIntegrationRegistry registry,
    ReaderServices services,
    ILogger<ProviderReader> logger) : IProviderReaderFactory
{
    public IProviderReader Create(ProviderOptions options)
    {
        var integration = registry.Get(options.Type);
        var parts = ProviderParts.Build(integration, options);
        var history = options.RestUrl is null ? null : integration as IHistoryIntegration;
        return new ProviderReader(options, parts.Protocol, parts.Backfill, services, logger, history);
    }
}
