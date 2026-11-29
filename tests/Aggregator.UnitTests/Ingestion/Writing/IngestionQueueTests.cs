using System.Threading.Channels;
using Aggregator.Ingestion.Writing.Batching;
using AwesomeAssertions;

namespace Aggregator.UnitTests.Ingestion.Writing;

public sealed class IngestionQueueTests
{
    [Fact]
    public async Task Completion_releases_blocked_producers_and_drains_only_accepted_items()
    {
        var queue = new IngestionQueue(Kit.Options(o => o.QueueCapacity = 1));
        await queue.EnqueueAsync(Kit.Item("accepted"), CancellationToken.None);
        var blocked = queue.EnqueueAsync(Kit.Item("waiting"), CancellationToken.None).AsTask();

        queue.Complete();

        await Assert.ThrowsAsync<ChannelClosedException>(() => blocked.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal("accepted", (await queue.Reader.ReadAsync()).Record!.TradeId);
        Assert.False(await queue.Reader.WaitToReadAsync());
    }

    [Fact]
    public async Task Many_concurrent_producers_lose_nothing()
    {
        var queue = new IngestionQueue(Kit.Options(o => o.QueueCapacity = 64));
        const int producers = 8;
        const int perProducer = 500;

        var consumer = Task.Run(async () =>
        {
            var seen = new List<string>();
            await foreach (var item in queue.Reader.ReadAllAsync())
            {
                seen.Add(item.Record!.TradeId);
            }

            return seen;
        });
        var writers = Enumerable.Range(0, producers).Select(p => Task.Run(async () =>
        {
            for (var i = 0; i < perProducer; i++)
            {
                await queue.EnqueueAsync(Kit.Item($"{p}-{i}"), CancellationToken.None);
            }
        })).ToArray();

        await Task.WhenAll(writers);
        queue.Complete();
        var received = await consumer;

        received.Should().HaveCount(producers * perProducer).And.OnlyHaveUniqueItems();
        for (var p = 0; p < producers; p++)
        {
            received.Where(id => id.StartsWith($"{p}-", StringComparison.Ordinal)).Should().BeInAscendingOrder(
                Comparer<string>.Create((a, b) => int.Parse(a[(a.IndexOf('-') + 1)..]).CompareTo(int.Parse(b[(b.IndexOf('-') + 1)..]))));
        }
    }

    [Fact]
    public async Task Full_queue_makes_the_producer_wait_and_drops_nothing()
    {
        var queue = new IngestionQueue(Kit.Options(o => o.QueueCapacity = 2));
        await queue.EnqueueAsync(Kit.Item("1"), CancellationToken.None);
        await queue.EnqueueAsync(Kit.Item("2"), CancellationToken.None);

        var third = queue.EnqueueAsync(Kit.Item("3"), CancellationToken.None).AsTask();

        queue.Count.Should().Be(2);
        queue.Capacity.Should().Be(2);
        third.IsCompleted.Should().BeFalse("a full queue applies backpressure instead of dropping");

        queue.Reader.TryRead(out var first).Should().BeTrue();
        await third;
        queue.Complete();
        var rest = await queue.Reader.ReadAllAsync().Select(i => i.Record!.TradeId).ToListAsync();

        first!.Record!.TradeId.Should().Be("1");
        rest.Should().Equal("2", "3");
    }

    [Fact]
    public async Task Waiting_producer_honours_cancellation()
    {
        var queue = new IngestionQueue(Kit.Options(o => o.QueueCapacity = 1));
        await queue.EnqueueAsync(Kit.Item("1"), CancellationToken.None);
        using var cts = new CancellationTokenSource();

        var blocked = queue.EnqueueAsync(Kit.Item("2"), cts.Token).AsTask();
        await cts.CancelAsync();

        await blocked.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        queue.Count.Should().Be(1);
    }

    [Fact]
    public async Task Complete_stops_accepting_but_keeps_queued_items_readable()
    {
        var queue = new IngestionQueue(Kit.Options());
        await queue.EnqueueAsync(Kit.Item("1"), CancellationToken.None);

        queue.Complete();

        await queue.Invoking(q => q.EnqueueAsync(Kit.Item("2"), CancellationToken.None).AsTask()).Should().ThrowAsync<ChannelClosedException>();
        (await queue.Reader.ReadAsync()).Record!.TradeId.Should().Be("1");
        (await queue.Reader.WaitToReadAsync()).Should().BeFalse();
    }
}
