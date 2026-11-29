using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Alpha.History;

internal sealed class BinanceSubscription(ProviderOptions provider, HistoryContext context,
    Func<string, BinanceHistory> create, ILogger logger)
{
    public async Task RunAsync(HistorySubscription subscribe, CancellationToken stop, CancellationToken abort)
    {
        var pairs = provider.Instruments.ToDictionary(p => p, create);
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                foreach (var pair in pairs.Values) await pair.RestoreAsync(stop);
                break;
            }
            catch (Exception ex) when (!stop.IsCancellationRequested)
            {
                logger.LogWarning(ex, "Retrying Binance history anchor lookup");
                await Task.Delay(context.RestoreRetryDelay(attempt), context.Time, stop);
            }
        }

        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(stop);
        var ct = lifetime.Token;
        long disconnected = context.Time.GetTimestamp();
        var workers = Task.WhenAll(pairs.Values.Select(pair => pair.RunRequestsAsync(ct)).Append(PollOfflineAsync()));
        try
        {
            await subscribe(() =>
            {
                Interlocked.Exchange(ref disconnected, -1);
                return Task.CompletedTask;
            }, () =>
            {
                Interlocked.Exchange(ref disconnected, context.Time.GetTimestamp());
                return Task.CompletedTask;
            }, async live =>
            {
                var first = pairs.Keys.ToHashSet();
                await foreach (var item in live.ReadAllAsync(abort))
                {
                    if (item.Record is { } boundary && first.Remove(boundary.Ticker))
                        await pairs[boundary.Ticker].ScheduleAsync(boundary.TradeId, abort);
                    await context.AcceptLiveAsync(item, abort);
                    if (item.Record is { } row) pairs[row.Ticker].Observe(row.TradeId);
                }
            });
        }
        finally
        {
            await lifetime.CancelAsync();
            try { await workers; } catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        }

        async Task PollOfflineAsync()
        {
            while (true)
            {
                var since = Interlocked.Read(ref disconnected);
                var delay = context.PollInterval;
                if (since >= 0)
                {
                    var remaining = context.FallbackDelay - context.Time.GetElapsedTime(since);
                    if (remaining > TimeSpan.Zero) delay = remaining;
                    else foreach (var pair in pairs.Values) await pair.ScheduleAsync(null, ct);
                }
                await Task.Delay(delay, context.Time, ct);
            }
        }
    }
}
