using Bogus;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Simulator.Api;
using Simulator.Faults;
using Simulator.Generation;
using Simulator.Protocols;
using Simulator.Storage;
using Simulator.Streaming;

namespace Simulator;

internal static class SimulatorServices
{
    public static IServiceCollection AddSimulator(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddSingleton<IValidateOptions<SimulatorOptions>, SimulatorOptionsValidator>();
        services.AddOptions<SimulatorOptions>().Bind(configuration).ValidateOnStart();

        // Everything below reads the options lazily, so a host that overrides the configuration after this call still wins.
        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton(sp => CreateExchange(Options(sp).Provider.Type));
        services.AddSingleton(sp => sp.GetRequiredService<SimulatorExchange>().Protocol);

        // One randomizer feeds the tick factory and the traffic generator; all of them run under the hub's lock.
        services.AddSingleton(sp => Options(sp).Seed is { } seed ? new Randomizer(seed) : new Randomizer());
        services.AddSingleton(sp => new TickFactory(
            sp.GetRequiredService<IProviderProtocol>().Markets,
            sp.GetRequiredService<Randomizer>(),
            new TradeNumbers(Path.Combine(Options(sp).StateDirectory, Options(sp).Provider.TypeName + ".ids")),
            Options(sp).Provider.Type == ProviderType.Deribit ? new TradeNumbers(Path.Combine(Options(sp).StateDirectory, "BTC-PERPETUAL.seq")) : null));
        services.AddSingleton<Api.HistoryQuota>();
        services.AddSingleton<TrafficGenerator>();

        services.AddSingleton(sp => new TickHistory(Options(sp).Retention));
        services.AddSingleton(sp => new SentLedger(Options(sp).SentLedgerSize));

        services.AddSingleton<FaultState>();
        services.AddSingleton<FaultInjector>();
        services.AddSingleton<KeepAlive>();
        services.AddSingleton<StreamHub>();
        services.AddSingleton<HandshakeGate>();
        services.AddSingleton<ConnectionHandler>();

        services.AddHostedService<GeneratorService>();
        services.AddHostedService<ChaosService>();
        return services;
    }

    private static SimulatorOptions Options(IServiceProvider services) => services.GetRequiredService<IOptions<SimulatorOptions>>().Value;

    private static SimulatorExchange CreateExchange(ProviderType type) => type switch
    {
        ProviderType.Alpha => new(new AlphaProtocol(), HistoryEndpoints.MapBinance),
        ProviderType.Deribit => new(new DeribitProtocol(), HistoryEndpoints.MapDeribit),
        ProviderType.Gamma => new(new GammaProtocol(), HistoryEndpoints.MapKraken),
        _ => throw new ArgumentOutOfRangeException(nameof(type)),
    };

}
