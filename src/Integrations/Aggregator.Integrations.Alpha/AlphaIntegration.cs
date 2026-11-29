using Aggregator.Integrations.Alpha.History;
using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Microsoft.Extensions.Logging;
using Aggregator.Modules.Ticks.Contracts.Recovery;

namespace Aggregator.Integrations.Alpha;

internal sealed class AlphaIntegration(BinanceHistoryClient http, IBinanceRecoveryStore store, ILogger<AlphaIntegration> logger) : IHistoryIntegration
{
    public string Type => "alpha";
    public IProviderProtocol CreateProtocol(ProviderOptions options) => new AlphaProtocol(options);
    public IBackfillClient? CreateBackfillClient(ProviderOptions options) => null;

    public Task RunHistoryAsync(ProviderOptions provider, HistoryContext context, HistorySubscription subscribe,
        CancellationToken stop, CancellationToken abort) =>
        new BinanceSubscription(provider, context, pair => new BinanceHistory(provider, pair, context, http, store, logger), logger)
            .RunAsync(subscribe, stop, abort);
}
