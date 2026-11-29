using Aggregator.Integrations.Core;

namespace Aggregator.Ingestion.Reading;

internal interface IProviderReaderFactory
{
    IProviderReader Create(ProviderOptions options);
}
