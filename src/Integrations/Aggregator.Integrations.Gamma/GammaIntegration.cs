using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Aggregator.Integrations.Gamma.History;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Gamma;

internal sealed class GammaIntegration(KrakenHistoryClient http, ILogger<GammaIntegration> logger) : IHistoryIntegration
{
    public string Type => "gamma";
    public IProviderProtocol CreateProtocol(ProviderOptions options) => new GammaProtocol(options);
    public IBackfillClient? CreateBackfillClient(ProviderOptions options) => null;

    public Task RunHistoryAsync(ProviderOptions provider, HistoryContext context, HistorySubscription subscribe,
        CancellationToken stop, CancellationToken abort) =>
        new PollingHistory(provider, context, pair => new KrakenHistory(provider, pair, context, http, logger), logger)
            .RunAsync(subscribe, stop, abort);
}
