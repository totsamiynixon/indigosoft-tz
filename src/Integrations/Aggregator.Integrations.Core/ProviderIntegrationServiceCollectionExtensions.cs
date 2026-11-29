using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.DependencyInjection;

namespace Aggregator.Integrations.Core;

public static class ProviderIntegrationServiceCollectionExtensions
{
    /// <summary>Registers the registry that resolves integrations by type. Idempotent.</summary>
    public static IServiceCollection AddProviderIntegrationRegistry(this IServiceCollection services)
    {
        services.TryAddSingleton<ProviderIntegrationRegistry>();
        return services;
    }

    /// <summary>What every <c>AddXxxIntegration()</c> calls: makes the provider type known to the registry. Idempotent.</summary>
    public static IServiceCollection AddProviderIntegration<TIntegration>(this IServiceCollection services)
        where TIntegration : class, IProviderIntegration
    {
        services.AddProviderIntegrationRegistry();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IProviderIntegration, TIntegration>());
        return services;
    }
}
