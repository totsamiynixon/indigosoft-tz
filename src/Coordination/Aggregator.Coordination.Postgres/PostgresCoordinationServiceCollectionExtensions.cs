using Aggregator.Coordination.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aggregator.Coordination.Postgres;

public static class PostgresCoordinationServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="IOwnershipCoordinator"/> for mode <c>Postgres</c>, with both the common and the
    /// PostgreSQL settings bound from one configuration section (the "Coordination" one). Register exactly one coordinator per host.
    /// </summary>
    public static IServiceCollection AddPostgresCoordination(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddCoordinationOptions(configuration);
        services.AddOptions<PostgresCoordinationOptions>().Bind(configuration);
        return services.AddPostgresCoordinator();
    }

    /// <summary>
    /// Registers <see cref="IOwnershipCoordinator"/> for mode <c>Postgres</c>, configured in code.
    /// The common settings keep their defaults unless <paramref name="configureCommon"/> sets them.
    /// </summary>
    public static IServiceCollection AddPostgresCoordination(
        this IServiceCollection services, Action<PostgresCoordinationOptions> configure, Action<CoordinationOptions>? configureCommon = null)
    {
        services.AddCoordinationOptions(configureCommon ?? (static _ => { }));
        services.AddOptions<PostgresCoordinationOptions>().Configure(configure);
        return services.AddPostgresCoordinator();
    }

    private static IServiceCollection AddPostgresCoordinator(this IServiceCollection services)
    {
        services.AddOptions<PostgresCoordinationOptions>().ValidateOnStart();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<PostgresCoordinationOptions>, PostgresCoordinationOptionsValidator>());
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IOwnershipCoordinator>(CreateCoordinator);
        return services;
    }

    private static PostgresAdvisoryLockCoordinator CreateCoordinator(IServiceProvider services)
    {
        var common = services.GetRequiredService<IOptions<CoordinationOptions>>().Value;
        var options = services.GetRequiredService<IOptions<PostgresCoordinationOptions>>().Value;
        var logger = services.GetRequiredService<ILogger<PostgresAdvisoryLockCoordinator>>();
        var connectionString = PostgresConnectionString.Create(options, common.InstanceId);
        return new PostgresAdvisoryLockCoordinator(
            common,
            options,
            new PostgresProviderLockFactory(connectionString, options.LockKeepaliveInterval, logger),
            new PostgresInstanceDirectory(connectionString, options.ApplicationNamePrefix),
            services.GetRequiredService<TimeProvider>(),
            logger);
    }
}
