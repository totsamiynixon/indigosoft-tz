using Aggregator.Coordination.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.DependencyInjection;

namespace Aggregator.Coordination.InProcess;

public static class InProcessCoordinationServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="IOwnershipCoordinator"/> for mode <c>Single</c>, with its settings bound from a
    /// configuration section (the "Coordination" one). Register exactly one coordinator per host.
    /// </summary>
    public static IServiceCollection AddInProcessCoordination(this IServiceCollection services, IConfiguration configuration) =>
        services.AddCoordinationOptions(configuration).AddSingleInstanceCoordinator();

    /// <summary>Registers <see cref="IOwnershipCoordinator"/> for mode <c>Single</c>, configured in code.</summary>
    public static IServiceCollection AddInProcessCoordination(this IServiceCollection services, Action<CoordinationOptions> configure) =>
        services.AddCoordinationOptions(configure).AddSingleInstanceCoordinator();

    private static IServiceCollection AddSingleInstanceCoordinator(this IServiceCollection services)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IOwnershipCoordinator, SingleInstanceCoordinator>();
        return services;
    }
}
