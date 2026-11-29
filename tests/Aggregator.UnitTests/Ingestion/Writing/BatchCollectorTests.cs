using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Writing.Batching;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;

namespace Aggregator.UnitTests.Ingestion.Writing;

public sealed class BatchCollectorTests
{
    private readonly FakeTimeProvider _time = new();

    private (IngestionQueue Queue, BatchCollector Collector) Create(int maxBatch = 3, int delayMs = 200)
    {
        var options = Kit.Options(o =>
        {
            o.MaxBatchSize = maxBatch;
            o.MaxBatchDelay = TimeSpan.FromMilliseconds(delayMs);
        });
        var queue = new IngestionQueue(options);
        return (queue, new BatchCollector(queue, options, _time));
    }

    [Fact]
    public async Task Grabs_everything_already_available_up_to_the_maximum_without_waiting()
    {
        var (queue, collector) = Create(maxBatch: 3);
        for (var i = 0; i < 8; i++)
        {
            await queue.EnqueueAsync(Kit.Item(i.ToString()), CancellationToken.None);
        }

        var first = new List<IngestItem>();
        var second = new List<IngestItem>();
        (await collector.CollectAsync(first, CancellationToken.None)).Should().BeTrue();
        (await collector.CollectAsync(second, CancellationToken.None)).Should().BeTrue();

        first.Select(i => i.Record!.TradeId).Should().Equal("0", "1", "2");
        second.Select(i => i.Record!.TradeId).Should().Equal("3", "4", "5");
    }

    [Fact]
    public async Task Partial_batch_is_flushed_when_the_delay_has_passed_since_the_first_item()
    {
        var (queue, collector) = Create(maxBatch: 10, delayMs: 200);
        await queue.EnqueueAsync(Kit.Item("a"), CancellationToken.None);
        var batch = new List<IngestItem>();

        var collecting = collector.CollectAsync(batch, CancellationToken.None).AsTask();
        await Kit.YieldManyAsync();
        collecting.IsCompleted.Should().BeFalse();

        _time.Advance(TimeSpan.FromMilliseconds(199));
        await Kit.YieldManyAsync();
        collecting.IsCompleted.Should().BeFalse("the delay is not over yet");

        _time.Advance(TimeSpan.FromMilliseconds(1));
        (await collecting).Should().BeTrue();
        batch.Should().HaveCount(1);
    }

    [Fact]
    public async Task Late_items_join_the_batch_until_the_delay_expires()
    {
        var (queue, collector) = Create(maxBatch: 10, delayMs: 200);
        await queue.EnqueueAsync(Kit.Item("a"), CancellationToken.None);
        var batch = new List<IngestItem>();
        var collecting = collector.CollectAsync(batch, CancellationToken.None).AsTask();

        await Kit.YieldManyAsync();
        _time.Advance(TimeSpan.FromMilliseconds(100));
        await queue.EnqueueAsync(Kit.Item("b"), CancellationToken.None);
        await Kit.YieldManyAsync();
        _time.Advance(TimeSpan.FromMilliseconds(100));
        await collecting;

        batch.Select(i => i.Record!.TradeId).Should().Equal("a", "b");
    }

    [Fact]
    public async Task Returns_remaining_items_and_then_false_once_the_queue_is_completed()
    {
        var (queue, collector) = Create(maxBatch: 10);
        await queue.EnqueueAsync(Kit.Item("a"), CancellationToken.None);
        queue.Complete();

        var last = new List<IngestItem>();
        (await collector.CollectAsync(last, CancellationToken.None)).Should().BeTrue();
        (await collector.CollectAsync([], CancellationToken.None)).Should().BeFalse();

        last.Should().HaveCount(1);
    }

    [Fact]
    public async Task Cancellation_keeps_the_items_already_taken_in_the_callers_list()
    {
        var (queue, collector) = Create(maxBatch: 10);
        await queue.EnqueueAsync(Kit.Item("a"), CancellationToken.None);
        using var cts = new CancellationTokenSource();
        var batch = new List<IngestItem>();

        var collecting = collector.CollectAsync(batch, cts.Token).AsTask();
        await Kit.YieldManyAsync();
        await cts.CancelAsync();

        await collecting.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        batch.Should().HaveCount(1, "nothing taken from the queue may be lost on cancellation");
    }
}
