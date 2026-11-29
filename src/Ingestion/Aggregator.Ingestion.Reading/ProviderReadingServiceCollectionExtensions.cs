using Aggregator.Coordination.Core;
using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Reading.Connections;
using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Reading;

/// <summary>
/// Registration of provider reading. The host still supplies <see cref="IIngestionQueue"/>,
/// <see cref="ITickQueries"/>, <see cref="IOwnershipCoordinator"/>, one <see cref="IProviderIntegration"/> per provider type and,
/// optionally, any number of <see cref="IReadinessGate"/>. Both options classes are validated at host start.
/// <para>
/// Call it AFTER <c>AddBatchWriting</c>: hosted services stop in reverse order of registration, so the readers must stop first (and
/// complete the queue) while the writer is still there to drain it.
/// </para>
/// </summary>
public static class ProviderReadingServiceCollectionExtensions
{
    /// <summary>
    /// Binds <see cref="ReadingOptions"/> (section <see cref="ReadingOptions.SectionName"/>) and <see cref="ProvidersOptions"/>
    /// (section <see cref="ProvidersOptions.SectionName"/>) from <paramref name="configuration"/>, the configuration ROOT: the two
    /// sections are not nested.
    /// </summary>
    public static IServiceCollection AddProviderReading(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<ReadingOptions>().Bind(configuration.GetSection(ReadingOptions.SectionName));
        services.AddOptions<ProvidersOptions>().Bind(configuration.GetSection(ProvidersOptions.SectionName));
        return services.AddProviderReadingServices();
    }

    /// <summary>
    /// Configures <see cref="ReadingOptions"/> in code. The providers are not configured here: add them to
    /// <see cref="ProvidersOptions"/> yourself (<c>services.AddOptions&lt;ProvidersOptions&gt;().Configure(...)</c>).
    /// </summary>
    public static IServiceCollection AddProviderReading(this IServiceCollection services, Action<ReadingOptions> configure)
    {
        services.AddOptions<ReadingOptions>().Configure(configure);
        return services.AddProviderReadingServices();
    }

    private static IServiceCollection AddProviderReadingServices(this IServiceCollection services)
    {
        services.AddOptions<ReadingOptions>().ValidateOnStart();
        services.AddOptions<ProvidersOptions>().ValidateOnStart();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<ReadingOptions>, ReadingOptionsValidator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<ProvidersOptions>, ProvidersOptionsValidator>());

        services.TryAddSingleton(TimeProvider.System);
        services.AddProviderIntegrationRegistry();
        services.TryAddSingleton<IWebSocketConnector, ClientWebSocketConnector>();
        services.TryAddSingleton(sp => new ReconnectPolicy(sp.GetRequiredService<IOptions<ReadingOptions>>().Value, Random.Shared.NextDouble));
        services.TryAddSingleton(sp => new ReaderServices(
            sp.GetRequiredService<IWebSocketConnector>(),
            sp.GetRequiredService<IIngestionQueue>(),
            sp.GetRequiredService<ITickQueries>(),
            sp.GetRequiredService<IDiskRecovery>(),
            sp.GetRequiredService<IOptions<ReadingOptions>>().Value,
            sp.GetRequiredService<ReconnectPolicy>(),
            sp.GetRequiredService<TimeProvider>()));
        services.TryAddSingleton<IProviderReaderFactory, ProviderReaderFactory>();
        services.TryAddSingleton<IngestionSupervisor>();
        services.AddHostedService<IngestionHostedService>();
        return services;
    }
}
