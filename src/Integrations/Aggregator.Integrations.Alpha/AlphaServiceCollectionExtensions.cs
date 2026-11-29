using Aggregator.Integrations.Alpha.History;
using Aggregator.Integrations.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Aggregator.Integrations.Alpha;

public static class AlphaServiceCollectionExtensions
{
    public static IServiceCollection AddAlphaIntegration(this IServiceCollection services)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<BinanceHistoryClient>();
        return services.AddProviderIntegration<AlphaIntegration>();
    }
}
