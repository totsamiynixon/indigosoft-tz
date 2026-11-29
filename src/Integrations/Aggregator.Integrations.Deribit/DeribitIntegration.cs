using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Aggregator.Integrations.Deribit.History;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aggregator.Integrations.Deribit;

internal sealed class DeribitIntegration(DeribitHistoryClient http, ITradeRecoveryCommands commands,
    IOptions<DeribitHistoryOptions> options, ILogger<DeribitRecovery> logger) : IHistoryIntegration
{
    public string Type => "deribit";
    public IProviderProtocol CreateProtocol(ProviderOptions options)
    {
        if (options.Instruments is not [DeribitProtocol.Instrument] || options.Id != "deribit-btc-perpetual" || options.RestUrl is null)
            throw new ArgumentException("Deribit requires source deribit-btc-perpetual, instrument BTC-PERPETUAL and RestUrl.");
        return new DeribitProtocol(options);
    }
    public IBackfillClient? CreateBackfillClient(ProviderOptions options) => null;

    public Task RunHistoryAsync(ProviderOptions provider, HistoryContext context, HistorySubscription subscribe,
        CancellationToken stop, CancellationToken abort) =>
        new DeribitRecovery(provider, new DeribitProtocol(provider), http, commands, options.Value, context, logger)
            .RunAsync(subscribe, stop, abort);
}
