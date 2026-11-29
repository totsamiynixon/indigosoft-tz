using System.Threading.Channels;
using Aggregator.Ingestion.Reading.Connections;
using Aggregator.Integrations.Core.Messages;

namespace Aggregator.Ingestion.Reading.History;

// A reconnect boundary drains the previous socket before the adapter can start its REST poll.
internal sealed class HistoryLiveStream(ReconnectLoop sockets, int capacity, CancellationToken stop, CancellationToken abort)
{
    public async Task SubscribeAsync(Func<Task> beforeSubscribe, Func<Task> disconnected,
        Func<ChannelReader<ParsedItem>, Task> consume)
    {
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(stop);
        Channel<ParsedItem>? live = null;
        Task consumer = Task.CompletedTask;
        sockets.BeforeSubscribe = async () =>
        {
            await beforeSubscribe();
            if (live is not null) return;
            live = Channel.CreateBounded<ParsedItem>(capacity);
            consumer = ConsumeAsync(live);
        };
        sockets.Disconnected = async () =>
        {
            await DrainAsync();
            await disconnected();
        };
        try { await sockets.RunAsync(item => live!.Writer.WriteAsync(item, abort), lifetime.Token); }
        finally { await DrainAsync(); }

        async Task ConsumeAsync(Channel<ParsedItem> channel)
        {
            try { await consume(channel.Reader); }
            finally
            {
                // Wake a blocked socket writer if the consumer fails or its drain deadline expires.
                if (channel.Writer.TryComplete()) await lifetime.CancelAsync();
            }
        }

        async Task DrainAsync()
        {
            live?.Writer.TryComplete();
            await consumer;
            live = null;
        }
    }
}
