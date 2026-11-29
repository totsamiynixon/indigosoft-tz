using System.Globalization;
using System.Text.Json;
using System.Threading.Channels;
using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Aggregator.Integrations.Core.Messages;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Alpha.History;

internal sealed class BinanceHistory(ProviderOptions provider, string instrument, HistoryContext context,
    BinanceHistoryClient http, IBinanceRecoveryStore store, ILogger logger)
{
    private readonly Channel<BinanceScan> _requests = Channel.CreateBounded<BinanceScan>(
        new BoundedChannelOptions(1) { FullMode = BoundedChannelFullMode.DropOldest });
    private readonly SemaphoreSlim _scheduling = new(1);
    private long _latest = -1;
    private int _busy;

    public async Task RestoreAsync(CancellationToken ct)
    {
        var latest = await context.Ticks.ExecuteAsync(new GetLatestTradeQuery(provider.Id, instrument), ct);
        if (latest is not null) Observe(latest.TradeId);
        var generation = Guid.NewGuid();
        var pending = await store.OpenAsync(provider.Id, instrument, null, null, generation, ct);
        if (pending is not null) Queue(generation, pending);
    }

    public void Observe(string key)
    {
        var id = Native(key);
        long previous;
        do
        {
            previous = Interlocked.Read(ref _latest);
            if (previous >= id) return;
        } while (Interlocked.CompareExchange(ref _latest, id, previous) != previous);
    }

    private static long Native(string key) => long.Parse(key.AsSpan(key.LastIndexOf(':') + 1), CultureInfo.InvariantCulture);

    public async Task ScheduleAsync(string? firstLiveKey, CancellationToken ct)
    {
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await OpenRangeAsync(firstLiveKey, ct);
                return;
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                logger.LogWarning(ex, "{Provider} {Pair} retrying durable archive boundary", provider.Id, instrument);
                await Task.Delay(context.RestoreRetryDelay(attempt), context.Time, ct);
            }
        }
    }

    private async Task OpenRangeAsync(string? firstLiveKey, CancellationToken ct)
    {
        await _scheduling.WaitAsync(ct);
        try
        {
            if (firstLiveKey is null && Volatile.Read(ref _busy) != 0) return;
            var latest = Interlocked.Read(ref _latest);
            if (firstLiveKey is not null && latest >= 0)
            {
                // The tail seen by the old socket can still be in the writer queue.
                var durable = await context.Ticks.ExecuteAsync(new GetLatestTradeQuery(provider.Id, instrument), ct);
                if (durable is not null) latest = Math.Min(latest, Native(durable.TradeId));
            }
            var generation = Guid.NewGuid();
            var pending = await store.OpenAsync(provider.Id, instrument, latest >= 0 ? latest : null,
                firstLiveKey is null ? null : Native(firstLiveKey), generation, ct);
            if (pending is not null || firstLiveKey is null) Queue(generation, pending);
        }
        finally { _scheduling.Release(); }
    }

    private void Queue(Guid generation, BinanceRecoveryRange? range)
    {
        Volatile.Write(ref _busy, 1);
        _requests.Writer.TryWrite(new BinanceScan(generation, range?.FromId, range?.UntilId));
    }

    public async Task RunRequestsAsync(CancellationToken ct)
    {
        await foreach (var job in _requests.Reader.ReadAllAsync(ct))
        {
            while (!_requests.Reader.TryPeek(out _))
            {
                try
                {
                    if (await ScanAsync(job, ct)) break;
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    logger.LogWarning(ex, "{Provider} {Pair} history waiting_retry from {From}", provider.Id, instrument, job.From);
                }
                await Task.Delay(context.PollInterval, context.Time, ct);
            }
            Volatile.Write(ref _busy, 0);
        }
    }

    private async Task<bool> ScanAsync(BinanceScan job, CancellationToken ct)
    {
        var cursor = job.From;
        while (!_requests.Reader.TryPeek(out _))
        {
            var path = $"/api/v3/historicalTrades?symbol={Uri.EscapeDataString(instrument)}&limit=1000";
            if (cursor.HasValue) path += $"&fromId={cursor}";
            var page = await http.GetAsync(provider, instrument, path, ct);
            if (page.GetArrayLength() == 0) return job.Until is null;
            var first = page[0].GetProperty("id").GetInt64();
            if (job.From is null)
            {
                // Cold offline start. Reserve the first returned trade before admitting any archive row.
                await _scheduling.WaitAsync(ct);
                try
                {
                    if (_requests.Reader.TryPeek(out _)) return true;
                    var range = await store.OpenAsync(provider.Id, instrument, first, null, job.Generation, ct);
                    job = job with { From = range!.FromId, Until = range.UntilId };
                    if (job.From != first) { cursor = job.From; continue; }
                }
                finally { _scheduling.Release(); }
            }
            else if (cursor == job.From && first != cursor)
            {
                logger.LogWarning("{Provider} {Pair} archive does not contain anchor {From}", provider.Id, instrument, cursor);
                return false;
            }

            List<TickRecord> records = [];
            List<RejectedRecord> rejected = [];
            long last = -1;
            foreach (var row in page.EnumerateArray())
            {
                var id = row.GetProperty("id").GetInt64();
                if (job.Until is { } target && id > target && target >= job.From)
                {
                    logger.LogWarning("{Provider} {Pair} archive skipped live boundary {Target}", provider.Id, instrument, target);
                    return false;
                }
                if (id < cursor || id <= last) throw new InvalidDataException("Unordered Binance page.");
                var now = context.Time.GetUtcNow();
                var key = TickNormalizer.TradeKey(instrument, id);
                var parsed = TickNormalizer.Normalize(provider.Id, key, instrument, Decimal(row.GetProperty("price")),
                    Decimal(row.GetProperty("qty")), TimestampConverter.FromUnixMilliseconds(row.GetProperty("time").GetInt64()), now)
                    .ToParsedItem(provider.Id, row.GetRawText(), now);
                await context.AcceptRecoveredAsync(parsed, ct);
                if (parsed.Rejection is { } refusal) rejected.Add(refusal);
                else records.Add(parsed.Record!);
                last = id;
                if (id >= job.Until) break;
            }

            while (!await store.PageStoredAsync(provider.Id, records, rejected, ct))
            {
                if (_requests.Reader.TryPeek(out _)) return true;
                await Task.Delay(context.PollInterval, context.Time, ct);
            }
            var finished = last >= job.Until;
            if (!await store.ConfirmAsync(provider.Id, instrument, job.Generation, last, finished, ct)) return true;
            Observe(TickNormalizer.TradeKey(instrument, last));
            if (finished) return true;
            if (page.GetArrayLength() < 1000)
            {
                if (job.Until is null) return true;
                cursor = last;
                await Task.Delay(context.PollInterval, context.Time, ct);
                continue;
            }
            cursor = checked(last + 1);
        }
        return true;
    }

    private static decimal Decimal(JsonElement value) =>
        TickNormalizer.TryReadDecimal(value.GetString(), out var n) ? n : throw new JsonException("Invalid Binance decimal.");
}
