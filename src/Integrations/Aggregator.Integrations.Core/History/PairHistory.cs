using System.Text.Json;
using Aggregator.Integrations.Core.Messages;
using Microsoft.Extensions.Logging;

namespace Aggregator.Integrations.Core.History;

/// <summary>Per-instrument history consumed in order across REST polls, snapshots and live data.</summary>
public abstract class PairHistory(ProviderOptions provider, string instrument, HistoryContext context, ILogger logger)
{
    protected ProviderOptions Provider { get; } = provider;
    protected string Instrument { get; } = instrument;
    protected HistoryContext Context { get; } = context;
    protected ILogger Logger { get; } = logger;
    private bool _first = true;
    public virtual Task RestoreAsync(CancellationToken ct) => Task.CompletedTask;
    public virtual Task CatchUpOnSubscribeAsync(CancellationToken ct) => Task.CompletedTask;
    protected abstract bool NeedsHistory(ParsedItem first);
    protected abstract Task<string> ReadPageRangeAsync(ParsedItem? boundary, CancellationToken ct);
    protected virtual void ResetCursor() { }

    public void BeginSession()
    {
        _first = true;
        ResetCursor();
    }

    public async ValueTask LiveAsync(ParsedItem item, CancellationToken stop, CancellationToken abort)
    {
        if (_first)
        {
            if (NeedsHistory(item))
            {
                try { await RecoverAsync(item, stop); }
                catch (OperationCanceledException) when (stop.IsCancellationRequested && !abort.IsCancellationRequested) { }
            }
            _first = false;
        }
        await Context.AcceptLiveAsync(item, abort);
        OnAccepted(item);
    }

    protected virtual void OnAccepted(ParsedItem item) { }

    protected async ValueTask AcceptRecoveredAsync(ParsedItem item, CancellationToken ct)
    {
        await Context.AcceptRecoveredAsync(item, ct);
        OnAccepted(item);
    }

    public async Task RecoverAsync(ParsedItem? boundary, CancellationToken ct)
    {
        try
        {
            var status = await ReadPageRangeAsync(boundary, ct);
            Logger.LogInformation("{Provider} {Pair} history {State}", Provider.Id, Instrument, status);
        }
        catch (HistoryBanException ex)
        {
            Logger.LogWarning(ex, "{Provider} {Pair} history waiting_retry: ban expiry is unknown; coverage is uncertain", Provider.Id, Instrument);
        }
        catch (Exception ex) when (ex is HttpRequestException or InvalidDataException or JsonException or
            KeyNotFoundException or FormatException or OverflowException or InvalidOperationException)
        {
            ResetCursor();
            Logger.LogWarning(ex, "{Provider} {Pair} history unavailable", Provider.Id, Instrument);
        }
    }

    protected static decimal DecimalText(JsonElement value) =>
        TickNormalizer.TryReadDecimal(value.GetString(), out var n) ? n : throw new JsonException("Expected decimal string.");
}
