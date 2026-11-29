using System.Collections.Concurrent;
using System.Threading.Channels;
using Aggregator.Ingestion.Core;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

/// <summary>The bounded queue between readers and the writer; tests play the writer.</summary>
internal sealed class FakeIngestionQueue(int capacity = 1000) : IIngestionQueue
{
    private static readonly TimeSpan SafetyNet = TimeSpan.FromSeconds(10);

    private readonly Channel<IngestItem> _channel = Channel.CreateBounded<IngestItem>(capacity);
    private int _completed;

    public ConcurrentQueue<Exception> EnqueueFailures { get; } = new();

    /// <summary>Runs inside <see cref="Complete"/>, so a test can order it against other events.</summary>
    public Action? OnComplete { get; set; }

    public ChannelReader<IngestItem> Reader => _channel.Reader;

    public int Count => _channel.Reader.Count;

    public int Capacity => capacity;

    public int CompleteCalls => Volatile.Read(ref _completed);

    public ValueTask EnqueueAsync(IngestItem item, CancellationToken cancellationToken) =>
        EnqueueFailures.TryDequeue(out var failure)
            ? throw failure
            : _channel.Writer.WriteAsync(item, cancellationToken);

    public void Complete()
    {
        Interlocked.Increment(ref _completed);
        _channel.Writer.TryComplete();
        OnComplete?.Invoke();
    }

    /// <summary>Reads exactly <paramref name="count"/> items (waiting for them), as the writer would.</summary>
    public async Task<IReadOnlyList<IngestItem>> TakeAsync(int count)
    {
        using var timeout = new CancellationTokenSource(SafetyNet);
        var items = new List<IngestItem>(count);
        try
        {
            while (items.Count < count)
            {
                items.Add(await _channel.Reader.ReadAsync(timeout.Token));
            }
        }
        catch (OperationCanceledException)
        {
            throw new TimeoutException($"Expected {count} queued item(s), got {items.Count}.");
        }

        return items;
    }

    public IReadOnlyList<IngestItem> Snapshot()
    {
        var items = new List<IngestItem>();
        while (_channel.Reader.TryRead(out var item))
        {
            items.Add(item);
        }

        return items;
    }
}
