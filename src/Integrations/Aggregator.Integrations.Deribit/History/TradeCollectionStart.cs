using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Deribit.History;

// WS and REST race only on first use. Keep the same candidate through an ambiguous commit or database outage.
internal sealed class TradeCollectionStart(ProviderOptions provider, ITradeRecoveryCommands commands, TimeSpan retryInterval, TimeProvider time, ILogger logger)
{
    private readonly SemaphoreSlim _gate = new(1);
    private long? _candidate;
    private volatile bool _saved;

    public async ValueTask EnsureAsync(long sequence, CancellationToken ct)
    {
        if (_saved) return;
        await _gate.WaitAsync(ct);
        try
        {
            _candidate ??= sequence;
            while (!_saved)
            {
                try
                {
                    var command = new StartTradeCollectionCommand(provider.Id, provider.Instruments.Single(), _candidate.Value);
                    await commands.ExecuteAsync(command, ct);
                    _saved = true;
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    logger.LogWarning(ex, "{Provider} waiting to persist start of collection", provider.Id);
                    await Task.Delay(retryInterval, time, ct);
                }
            }
        }
        finally { _gate.Release(); }
    }
}
