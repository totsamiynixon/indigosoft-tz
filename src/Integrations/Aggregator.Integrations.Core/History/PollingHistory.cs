using System.Threading.Channels;
using Aggregator.Integrations.Core.Messages;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Core.History;

public sealed class PollingHistory(ProviderOptions provider, HistoryContext context,
    Func<string, PairHistory> createPair, ILogger logger)
{
    public async Task RunAsync(HistorySubscription subscribe, CancellationToken stop, CancellationToken abort)
    {
        var pairs = provider.Instruments.ToDictionary(pair => pair, createPair);
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                foreach (var pair in pairs.Values) await pair.RestoreAsync(stop);
                break;
            }
            catch (Exception ex) when (!stop.IsCancellationRequested)
            {
                logger.LogWarning(ex, "{Provider} history waiting_retry for durable anchor", provider.Id);
                await Task.Delay(context.RestoreRetryDelay(attempt), context.Time, stop);
            }
        }

        CancellationTokenSource? offline = null;
        Task polling = Task.CompletedTask;
        try
        {
            await DisconnectedAsync();
            await subscribe(StopPollingAsync, DisconnectedAsync, ConsumeAsync);
        }
        finally { await StopPollingAsync(); }

        Task DisconnectedAsync()
        {
            if (offline is null)
            {
                foreach (var pair in pairs.Values) pair.BeginSession();
                offline = CancellationTokenSource.CreateLinkedTokenSource(stop);
                polling = Task.WhenAll(pairs.Values.Select(pair => PollAsync(pair, offline.Token)));
            }
            return Task.CompletedTask;
        }

        async Task StopPollingAsync()
        {
            if (offline is null) return;
            await offline.CancelAsync();
            try { await polling; }
            finally { offline.Dispose(); offline = null; }
        }

        async Task ConsumeAsync(ChannelReader<ParsedItem> live)
        {
            foreach (var pair in pairs.Values) pair.BeginSession();
            try { await Task.WhenAll(pairs.Values.Select(pair => pair.CatchUpOnSubscribeAsync(stop))); }
            catch (OperationCanceledException) when (stop.IsCancellationRequested && !abort.IsCancellationRequested) { }
            await foreach (var item in live.ReadAllAsync(abort))
            {
                var instrument = item.Record?.Ticker ?? item.Anonymous?.Pair;
                if (instrument is null) await context.AcceptLiveAsync(item, abort);
                else await pairs[instrument].LiveAsync(item, stop, abort);
            }
        }
    }

    private async Task PollAsync(PairHistory pair, CancellationToken ct)
    {
        try
        {
            await Task.Delay(context.FallbackDelay, context.Time, ct);
            while (true)
            {
                await pair.RecoverAsync(null, ct);
                await Task.Delay(context.PollInterval, context.Time, ct);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
    }
}
