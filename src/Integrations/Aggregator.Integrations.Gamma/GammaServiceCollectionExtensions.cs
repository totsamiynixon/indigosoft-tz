using Aggregator.Integrations.Core;
using Aggregator.Integrations.Gamma.History;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Aggregator.Integrations.Gamma;

public static class GammaServiceCollectionExtensions
{
    /// <summary>Makes the "gamma" provider type known to the host. The container must provide logging. Idempotent.</summary>
    public static IServiceCollection AddGammaIntegration(this IServiceCollection services)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<KrakenHistoryClient>();
        return services.AddProviderIntegration<GammaIntegration>();
    }
}
