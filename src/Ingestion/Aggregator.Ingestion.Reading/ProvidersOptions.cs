using Aggregator.Integrations.Core;

namespace Aggregator.Ingestion.Reading;

/// <summary>
/// The "Providers" configuration section: one entry per provider instance. Validated when the host starts (see
/// <c>ProvidersOptionsValidator</c>), so a misconfigured deployment fails fast with every problem listed.
/// </summary>
public sealed class ProvidersOptions : List<ProviderOptions>
{
    public const string SectionName = "Providers";
}
