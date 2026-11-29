using System.Globalization;
using System.Text.Json;
using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Aggregator.Integrations.Core.Messages;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Gamma.History;

internal sealed class KrakenHistory(ProviderOptions provider, string instrument, HistoryContext context,
    KrakenHistoryClient http, ILogger logger) : PairHistory(provider, instrument, context, logger)
{
    private string? _cursor;

    protected override void ResetCursor() => _cursor = null;

    protected override bool NeedsHistory(ParsedItem first)
    {
        var tail = Context.ObservationTail!(Instrument);
        if (tail.Length == 0) return false;
        if (first.Anonymous?.Trades is { Count: > 0 } snapshot && SnapshotOverlap.Length(tail, snapshot) == 0) return true;
        Logger.LogInformation("{Provider} {Pair} history uncertain: WS snapshot overlap is inferred", Provider.Id, Instrument);
        return false;
    }

    protected override async Task<string> ReadPageRangeAsync(ParsedItem? first, CancellationToken ct)
    {
        var snapshot = first?.Anonymous;
        var tail = Context.ObservationTail!(Instrument);
        var lower = tail.LastOrDefault()?.ExchangeTime;
        var upper = snapshot?.Trades.FirstOrDefault()?.ExchangeTime;
        var cursor = _cursor ?? (lower is { } seconds
            ? (decimal.Floor(seconds * 1_000_000_000m) - 1).ToString("0", CultureInfo.InvariantCulture) : null);
        var align = _cursor is null;
        while (true)
        {
            var restPair = Uri.EscapeDataString(Instrument.Replace("/", "", StringComparison.Ordinal));
            var path = $"/0/public/Trades?pair={restPair}&count=1000";
            if (cursor is not null) path += "&since=" + Uri.EscapeDataString(cursor);
            var page = await ReadPageAsync(path, cursor, ct);
            var trades = page.Trades.Where(t => !(t.ExchangeTime < lower || t.ExchangeTime >= upper)).ToArray();
            if (trades.Length > 0)
                await AcceptRecoveredAsync(new ParsedItem(null, null, null, null, new AnonymousTrades(Instrument, align, trades, Context.Time.GetUtcNow())), ct);
            if (upper.HasValue && page.Trades.Any(t => t.ExchangeTime >= upper)) break;
            if (page.Trades.Count > 0) _cursor = page.Next;
            if (page.Trades.Count < 1000) break;
            cursor = page.Next;
            align = false;
        }
        // v1 has no shared identity across REST and WS, including timestamp ties at the snapshot boundary.
        return "uncertain";
    }

    private async Task<KrakenTradesPage> ReadPageAsync(string path, string? cursor, CancellationToken ct)
    {
        const int maxAttempts = 3;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var response = await http.GetAsync(Provider, Instrument, path, ct);
                var page = KrakenTradesPage.Parse(response, Instrument);
                if (page.Trades.Count > 0 && page.Next == cursor)
                    throw new InvalidDataException("Kraken cursor did not advance.");
                return page;
            }
            catch (Exception ex) when (attempt < maxAttempts && (ex is InvalidDataException or JsonException or
                InvalidOperationException or KeyNotFoundException or FormatException or OverflowException))
            {
                Logger.LogWarning(ex, "{Provider} {Pair} history waiting_retry after invalid page (attempt {Attempt})",
                    Provider.Id, Instrument, attempt);
                await Task.Delay(Context.PollInterval, Context.Time, ct);
            }
        }
    }
}
