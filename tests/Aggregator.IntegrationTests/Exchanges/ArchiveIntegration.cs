using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Aggregator.Integrations.Core.Messages;

namespace Aggregator.IntegrationTests.Exchanges;

internal sealed class ArchiveIntegration : IHistoryIntegration, IDisposable
{
    private readonly HttpClient _http = new();
    public string Type => "archive";
    public IProviderProtocol CreateProtocol(ProviderOptions provider) => new ArchiveProtocol(provider);
    public IBackfillClient? CreateBackfillClient(ProviderOptions provider) => null;

    public Task RunHistoryAsync(ProviderOptions provider, HistoryContext context, HistorySubscription subscribe,
        CancellationToken stop, CancellationToken abort)
    {
        var protocol = CreateProtocol(provider);
        string? lastKey = null;
        return subscribe(async () =>
        {
            if (lastKey is null) return;
            var url = new Uri(provider.RestUrl!, "/archive?after=" + Uri.EscapeDataString(lastKey));
            var row = await _http.GetStringAsync(url, stop);
            var message = (RecordsMessage)protocol.Parse(row, context.Time.GetUtcNow());
            foreach (var item in message.Items) await context.AcceptRecoveredAsync(item, stop);
        }, () => Task.CompletedTask, async live =>
        {
            await foreach (var item in live.ReadAllAsync(abort))
            {
                await context.AcceptLiveAsync(item, abort);
                lastKey = item.Record!.TradeId;
            }
        });
    }

    public void Dispose() => _http.Dispose();
}
