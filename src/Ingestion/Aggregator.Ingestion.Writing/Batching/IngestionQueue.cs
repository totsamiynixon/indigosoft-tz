using System.Threading.Channels;
using Aggregator.Core;
using Aggregator.Ingestion.Core;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Writing.Batching;

/// <summary>
/// The bounded channel between the provider readers (many producers) and the batch writer (the single consumer).
/// When it is full producers wait: that is the backpressure towards the provider sockets, and nothing is ever dropped.
/// Enqueueing after <see cref="Complete"/> throws <see cref="ChannelClosedException"/>.
/// </summary>
internal sealed class IngestionQueue : IIngestionQueue
{
    private readonly Channel<IngestItem> _channel;

    public IngestionQueue(IOptions<WritingOptions> options)
    {
        Capacity = options.Value.QueueCapacity;
        _channel = Channel.CreateBounded<IngestItem>(new BoundedChannelOptions(Capacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false,
        });

        AggregatorTelemetry.Meter.CreateObservableGauge("tick.queue.depth", () => Count, description: "Items waiting in the ingestion queue");
        AggregatorTelemetry.Meter.CreateObservableGauge("tick.queue.capacity", () => Capacity, description: "Capacity of the ingestion queue");
    }

    public ChannelReader<IngestItem> Reader => _channel.Reader;

    public int Count => _channel.Reader.Count;

    public int Capacity { get; }

    public async ValueTask EnqueueAsync(IngestItem item, CancellationToken cancellationToken)
    {
        await _channel.Writer.WriteAsync(item, cancellationToken);
        if (LabTrace.Enabled) LabTrace.Write("queue.accepted", new { item, depth = Count });
        AggregatorTelemetry.Enqueued.Add(1, new KeyValuePair<string, object?>("provider", item.ProviderId));
    }

    public void Complete() => _channel.Writer.TryComplete();
}
