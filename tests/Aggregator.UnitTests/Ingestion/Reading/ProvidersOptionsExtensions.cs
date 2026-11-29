using Aggregator.Ingestion.Reading;
using Aggregator.Integrations.Core;

namespace Aggregator.UnitTests.Ingestion.Reading;

internal static class ProvidersOptionsExtensions
{
    public static ProvidersOptions With(this ProvidersOptions options, IEnumerable<ProviderOptions> providers)
    {
        options.AddRange(providers);
        return options;
    }
}
