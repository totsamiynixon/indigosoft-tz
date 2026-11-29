using Aggregator.Integrations.Core;
using Aggregator.Integrations.Deribit.History;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Aggregator.Integrations.Deribit;

public static class DeribitServiceCollectionExtensions
{
    /// <summary>
    /// Makes the "deribit" provider type known to the host; providers of this type are then added by configuration only.
    /// The container must provide logging. Idempotent.
    /// </summary>
    public static IServiceCollection AddDeribitIntegration(this IServiceCollection services)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<DeribitHistoryClient>();
        services.AddOptions<DeribitHistoryOptions>().BindConfiguration("Ingestion:Reading")
            .Validate(o => o.DeribitEmptyGapLifetime > TimeSpan.Zero && o.DeribitMaxGapBackoff >= o.HistoryPollInterval,
                "DeribitEmptyGapLifetime must be positive and DeribitMaxGapBackoff must cover HistoryPollInterval.")
            .ValidateOnStart();
        return services.AddProviderIntegration<DeribitIntegration>();
    }
}
