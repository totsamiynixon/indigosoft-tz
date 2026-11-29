using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Aggregator.Coordination.Core;

/// <summary>
/// Building blocks shared by every coordinator project. Each implementation project registers only itself (and calls these for the
/// common settings); the host reads <c>Coordination:Mode</c> from its own configuration and calls the matching
/// <c>AddInProcessCoordination</c> or <c>AddPostgresCoordination</c>.
/// </summary>
public static class CoordinationServiceCollectionExtensions
{
    /// <summary>Binds <see cref="CoordinationOptions"/> from a configuration section (the "Coordination" one) and validates it at startup.</summary>
    public static IServiceCollection AddCoordinationOptions(this IServiceCollection services, IConfiguration section)
    {
        services.AddOptions<CoordinationOptions>().Bind(section);
        return services.AddCoordinationOptionsValidation();
    }

    /// <summary>Configures <see cref="CoordinationOptions"/> in code and validates it at startup.</summary>
    public static IServiceCollection AddCoordinationOptions(this IServiceCollection services, Action<CoordinationOptions> configure)
    {
        services.AddOptions<CoordinationOptions>().Configure(configure);
        return services.AddCoordinationOptionsValidation();
    }

    private static IServiceCollection AddCoordinationOptionsValidation(this IServiceCollection services)
    {
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<CoordinationOptions>, CoordinationOptionsValidator>());
        services.AddOptions<CoordinationOptions>().ValidateOnStart();
        return services;
    }
}
