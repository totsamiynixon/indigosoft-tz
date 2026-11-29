using System.Text.Json;
using System.Threading.Channels;
using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Deribit.History;

internal sealed class DeribitRecovery(ProviderOptions provider, DeribitProtocol protocol, DeribitHistoryClient http,
    ITradeRecoveryCommands commands, DeribitHistoryOptions options, HistoryContext context, ILogger logger)
{
    private readonly TradeCollectionStart _start = new(provider, commands, context.PollInterval, context.Time, logger);
    private const string Pair = DeribitProtocol.Instrument;
    private const string Path = "/api/v2/public/get_last_trades_by_instrument?instrument_name=" + Pair;
    private readonly DeribitRequestCredits _subscriptions = new(context.Time, 30_000, 3_000);
    private readonly Channel<bool> _connectionChanges = Channel.CreateBounded<bool>(new BoundedChannelOptions(1)
    {
        FullMode = BoundedChannelFullMode.DropOldest, SingleReader = true
    });
    private long _disconnectedAt = context.Time.GetTimestamp();
    private int _probeHead;
    private static readonly TimeSpan DiscoveryInterval = TimeSpan.FromMilliseconds(250);
    private static readonly TimeSpan LeaseDuration = TimeSpan.FromMinutes(1);

    private async Task OnSubscribeAsync(CancellationToken ct)
    {
        for (var wait = _subscriptions.TryTake(); wait > TimeSpan.Zero; wait = _subscriptions.TryTake())
            await Task.Delay(wait, context.Time, ct);
        Interlocked.Exchange(ref _disconnectedAt, -1);
        Interlocked.Exchange(ref _probeHead, 1);
        _connectionChanges.Writer.TryWrite(true);
    }

    private Task OnDisconnectAsync()
    {
        if (Interlocked.CompareExchange(ref _disconnectedAt, context.Time.GetTimestamp(), -1) == -1)
            _connectionChanges.Writer.TryWrite(true);
        return Task.CompletedTask;
    }

    public async Task RunAsync(HistorySubscription subscribe, CancellationToken stop, CancellationToken abort)
    {
        using var polling = CancellationTokenSource.CreateLinkedTokenSource(stop);
        var workers = Task.WhenAll(ProbeHeadAsync(polling.Token), RecoverGapsAsync(polling.Token), RecoverGapsAsync(polling.Token));
        try
        {
            await subscribe(() => OnSubscribeAsync(stop), OnDisconnectAsync, async live =>
            {
                await foreach (var item in live.ReadAllAsync(abort))
                {
                    await EnsureStartAsync(item, abort);
                    await context.AcceptLiveAsync(item, abort);
                }
            });
        }
        finally
        {
            await polling.CancelAsync();
            await workers;
        }
    }

    private async ValueTask EnsureStartAsync(ParsedItem item, CancellationToken ct)
    {
        if (item.Seq is { } number) await _start.EnsureAsync(number, ct);

    }

    private async ValueTask AcceptRecoveredAsync(ParsedItem item, CancellationToken ct)
    {
        await EnsureStartAsync(item, ct);
        await context.AcceptRecoveredAsync(item, ct);
    }

    private async Task ProbeHeadAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var offlineSince = Interlocked.Read(ref _disconnectedAt);
            if (offlineSince >= 0)
            {
                var remaining = context.FallbackDelay - context.Time.GetElapsedTime(offlineSince);
                if (remaining > TimeSpan.Zero)
                {
                    await WaitForChangeAsync(remaining, ct);
                    continue;
                }
            }
            try
            {
                if (Interlocked.Exchange(ref _probeHead, 0) != 0 || offlineSince >= 0)
                {
                    var head = await RequestAsync("&sorting=desc&count=1", ct);
                    foreach (var row in head.GetProperty("trades").EnumerateArray())
                    {
                        var item = protocol.ParseTrade(row, context.Time.GetUtcNow());
                        await AcceptRecoveredAsync(item, ct);
                    }
                }
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                Interlocked.Exchange(ref _probeHead, 1);
                logger.LogWarning(ex, "{Provider} history waiting_retry; durable position preserved", provider.Id);
            }

            await WaitForChangeAsync(context.PollInterval, ct);
        }
    }

    private async Task WaitForChangeAsync(TimeSpan delay, CancellationToken ct)
    {
        using var timeout = new CancellationTokenSource(delay, context.Time);
        using var wait = CancellationTokenSource.CreateLinkedTokenSource(ct, timeout.Token);
        try { await _connectionChanges.Reader.ReadAsync(wait.Token); }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested && timeout.IsCancellationRequested) { }
    }

    private async Task RecoverGapsAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var lease = Guid.NewGuid();
                var gap = await commands.ExecuteAsync(new ClaimTradeGapCommand(provider.Id, lease, LeaseDuration), ct);
                if (gap is not null)
                {
                    await RecoverPageAsync(gap, lease, ct);
                    continue;
                }
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                logger.LogWarning(ex, "{Provider} recovery scheduler waiting_retry", provider.Id);
            }
            await Task.Delay(DiscoveryInterval, context.Time, ct);
        }
    }

    private async Task RecoverPageAsync(TradeGapAttempt gap, Guid lease, CancellationToken stop)
    {
        var outcome = TradePageOutcome.Unavailable;
        using var deadline = new CancellationTokenSource(LeaseDuration / 2, context.Time);
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(stop, deadline.Token);
        try
        {
            var page = await RequestAsync($"&start_seq={gap.First}&end_seq={gap.Last}&sorting=asc&count=1000", attempt.Token);
            var rows = page.GetProperty("trades");
            var hasMore = page.GetProperty("has_more").GetBoolean();
            var received = 0;
            foreach (var row in rows.EnumerateArray())
            {
                var item = protocol.ParseTrade(row, context.Time.GetUtcNow());
                if (item.Seq < gap.First || item.Seq > gap.Last) throw new InvalidDataException("Trade outside requested range.");
                await AcceptRecoveredAsync(item, attempt.Token);
                if (Aggregator.Core.LabTrace.Enabled)
                    Aggregator.Core.LabTrace.Write("history.recovered", new { provider = provider.Id, seq = item.Seq, gap.First, gap.Last });
                if (item.Seq.HasValue) received++;
            }
            if (received == 0)
                logger.LogInformation("{Provider} history uncertain in {First}–{Last}; {Count} rows returned",
                    provider.Id, gap.First, gap.Last, rows.GetArrayLength());
            if (received > 0) outcome = TradePageOutcome.Received;
            else if (rows.GetArrayLength() == 0 && !hasMore) outcome = TradePageOutcome.Empty;
        }
        catch (Exception ex) when (!stop.IsCancellationRequested)
        {
            logger.LogWarning(ex, "{Provider} history waiting_retry for {First}–{Last}", provider.Id, gap.First, gap.Last);
        }

        var delay = context.PollInterval;
        if (outcome == TradePageOutcome.Empty)
        {
            var seconds = delay.TotalSeconds * Math.Pow(2, Math.Min(gap.EmptyAttempts, 30));
            delay = TimeSpan.FromSeconds(Math.Min(seconds, options.DeribitMaxGapBackoff.TotalSeconds));
        }
        await commands.ExecuteAsync(new FinishTradeGapCommand(gap.Id, lease, outcome, delay,
            options.DeribitEmptyGapLifetime), stop);
    }

    private Task<JsonElement> RequestAsync(string parameters, CancellationToken ct) =>
        http.GetAsync(provider, Path + parameters, ct);
}
