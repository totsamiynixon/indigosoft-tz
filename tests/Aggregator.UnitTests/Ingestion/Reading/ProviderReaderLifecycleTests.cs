using System.Net.WebSockets;
using Aggregator.UnitTests.Ingestion.Reading.Fakes;
using AwesomeAssertions;

namespace Aggregator.UnitTests.Ingestion.Reading;

/// <summary>Isolation between providers, backpressure and cancellation of every wait the reader can be in.</summary>
public sealed class ProviderReaderLifecycleTests
{
    private static TimeSpan Ms(double ms) => TimeSpan.FromMilliseconds(ms);

    [Fact]
    public async Task A_parser_exception_in_one_provider_only_restarts_that_provider()
    {
        var rig = new ReaderRig();
        var crashing = new ScriptedSocket().Text("tick a1 - -").Text("boom").Text("tick never-read - -");
        var recovered = new ScriptedSocket().Text("tick a2 - -");
        var healthy = new ScriptedSocket().Text("tick b1 - -");
        rig.Connector.Script("crashing", Connect.To(crashing), Connect.To(recovered));
        rig.Connector.Script("healthy", Connect.To(healthy));
        await using var a = rig.Start(ReadKit.Options("crashing"), new TestProtocol("crashing", hasSequence: false));
        await using var b = rig.Start(ReadKit.Options("healthy"), new TestProtocol("healthy", hasSequence: false));
        await ReadKit.EventuallyAsync(() => crashing.Disposed, "the crashed session to be dropped");

        healthy.Text("tick b2 - -");
        await rig.Time.FireAsync(Ms(500));

        var items = await rig.Queue.TakeAsync(4);
        items.Where(i => i.ProviderId == "healthy").TradeIds().Should().Equal("b1", "b2");
        items.Where(i => i.ProviderId == "crashing").TradeIds().Should().Equal("a1", "a2");
        rig.Connector.Attempts("healthy").Should().Be(1, "the other provider was never disturbed");
        rig.Connector.Attempts("crashing").Should().Be(2);
        rig.Log.Logged(114).Should().BeTrue("the parser exception is logged");
    }

    [Fact]
    public async Task One_provider_that_cannot_connect_does_not_delay_another()
    {
        var rig = new ReaderRig();
        var healthy = new ScriptedSocket().Text("tick ok - -");
        rig.Connector.Script("down", Connect.Refused(), Connect.Refused(), Connect.Refused());
        rig.Connector.Script("up", Connect.To(healthy));
        await using var down = rig.Start(ReadKit.Options("down"), new TestProtocol("down"));
        await using var up = rig.Start(ReadKit.Options("up"), new TestProtocol("up", hasSequence: false));

        (await rig.Queue.TakeAsync(1)).Single().ProviderId.Should().Be("up");
    }

    [Fact]
    public async Task A_full_queue_blocks_the_socket_reader_and_nothing_is_dropped()
    {
        const int total = 10;
        var rig = new ReaderRig(queueCapacity: 2, configure: o => o.BackfillLiveBufferCapacity = 1);
        var socket = new ScriptedSocket();
        for (var i = 1; i <= total; i++)
        {
            socket.Text($"tick c{i} 1 {i}");
        }

        rig.Connector.Script("backpressure", Connect.To(socket));
        await using var reader = rig.Start(ReadKit.Options("backpressure"), new TestProtocol("backpressure"));

        // 2 in the queue, 1 held by the processor, 1 in the live buffer, 1 held by the socket reader: 5 frames stay unread.
        await ReadKit.EventuallyAsync(() => socket.PendingFrames == 5, "the pipeline to fill up");
        rig.Queue.Count.Should().Be(2);

        var items = await rig.Queue.TakeAsync(total);

        items.TradeIds().Should().Equal(Enumerable.Range(1, total).Select(i => $"c{i}"));
    }

    [Fact]
    public async Task Stopping_finishes_the_items_already_received_before_returning()
    {
        var rig = new ReaderRig(queueCapacity: 1, configure: o => o.BackfillLiveBufferCapacity = 1);
        var socket = new ScriptedSocket();
        for (var i = 1; i <= 5; i++)
        {
            socket.Text($"tick d{i} - -");
        }

        rig.Connector.Script("drain", Connect.To(socket));
        await using var reader = rig.Start(ReadKit.Options("drain"), new TestProtocol("drain", hasSequence: false));
        await ReadKit.EventuallyAsync(() => socket.PendingFrames == 1, "the pipeline to fill up");

        await reader.RequestStopAsync();
        reader.Completion.IsCompleted.Should().BeFalse("received items are still waiting for room in the queue");

        var items = await rig.Queue.TakeAsync(5);
        await reader.Completion.WaitAsync(TimeSpan.FromSeconds(10));

        items.TradeIds().Should().Equal("d1", "d2", "d3", "d4", "d5");
        rig.Queue.Snapshot().Should().BeEmpty("nothing is enqueued after the reader returned");
        socket.Disposed.Should().BeTrue();
        socket.LocalCloseStatus.Should().Be(WebSocketCloseStatus.NormalClosure);
    }

    [Fact]
    public async Task An_abort_abandons_items_stuck_behind_a_full_queue_and_still_returns()
    {
        var rig = new ReaderRig(queueCapacity: 1, configure: o => o.BackfillLiveBufferCapacity = 1);
        var socket = new ScriptedSocket();
        for (var i = 1; i <= 4; i++)
        {
            socket.Text($"tick e{i} - -");
        }

        rig.Connector.Script("abort", Connect.To(socket));
        await using var reader = rig.Start(ReadKit.Options("abort"), new TestProtocol("abort", hasSequence: false));
        await ReadKit.EventuallyAsync(() => socket.PendingFrames == 0 && rig.Queue.Count == 1, "the pipeline to fill up");

        await reader.RequestStopAsync();
        await reader.AbortAsync();

        await reader.Completion.WaitAsync(TimeSpan.FromSeconds(10));
        rig.Log.Logged(141).Should().BeTrue("the abandoned items are logged");
    }

    [Fact]
    public async Task An_abort_also_cuts_a_backfill_that_never_answers()
    {
        var rig = new ReaderRig();
        var socket = new ScriptedSocket().Text("tick f1 1 1").Text("tick f9 1 9");
        var backfill = new FakeBackfillClient("abort-backfill") { Gate = new TaskCompletionSource() };
        rig.Connector.Script("abort-backfill", Connect.To(socket));
        await using var reader = rig.Start(ReadKit.Options("abort-backfill"), new TestProtocol("abort-backfill", hasBackfill: true), backfill);
        await ReadKit.EventuallyAsync(() => backfill.Calls.Count == 1, "the backfill request");

        await reader.AbortAsync();

        await reader.Completion.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task Stopping_while_waiting_to_reconnect_returns_without_another_attempt()
    {
        var rig = new ReaderRig();
        rig.Connector.Script("stop-backoff", Connect.Refused());
        await using var reader = rig.Start(ReadKit.Options("stop-backoff"), new TestProtocol("stop-backoff"));
        await rig.Time.WaitForTimerAsync(Ms(500));

        await reader.StopAsync();

        rig.Connector.Attempts("stop-backoff").Should().Be(1);
    }

    [Fact]
    public async Task Stopping_while_a_handshake_hangs_returns()
    {
        var rig = new ReaderRig();
        rig.Connector.Script("stop-connect", Connect.Hang());
        await using var reader = rig.Start(ReadKit.Options("stop-connect"), new TestProtocol("stop-connect"));
        await rig.Time.WaitForTimerAsync(TimeSpan.FromSeconds(5));

        await reader.StopAsync();

        rig.Connector.Attempts("stop-connect").Should().Be(1);
    }

    [Fact]
    public async Task Stopping_while_connected_and_silent_closes_the_socket_normally()
    {
        var rig = new ReaderRig();
        var socket = new ScriptedSocket();
        rig.Connector.Script("stop-idle", Connect.To(socket));
        await using var reader = rig.Start(ReadKit.Options("stop-idle"), new TestProtocol("stop-idle"));
        await rig.Time.WaitForTimerAsync(TimeSpan.FromSeconds(10));

        await reader.StopAsync();

        socket.Disposed.Should().BeTrue();
        socket.LocalCloseStatus.Should().Be(WebSocketCloseStatus.NormalClosure);
        rig.Connector.Attempts("stop-idle").Should().Be(1, "a stop is not a failure: no reconnect");
    }

    [Fact]
    public async Task Stopping_while_the_checkpoint_is_being_retried_returns()
    {
        var rig = new ReaderRig();
        rig.Ticks.Failures.Enqueue(new InvalidOperationException("database is down"));
        await using var reader = rig.Start(ReadKit.Options("stop-checkpoint"), new TestProtocol("stop-checkpoint"));
        await rig.Time.WaitForTimerAsync(Ms(500));

        await reader.StopAsync();

        rig.Connector.Attempts("stop-checkpoint").Should().Be(0);
    }

    [Fact]
    public async Task A_reader_that_is_disposed_right_after_start_leaves_nothing_running()
    {
        var rig = new ReaderRig();
        var socket = new ScriptedSocket();
        rig.Connector.Script("quick", Connect.To(socket));

        await using (rig.Start(ReadKit.Options("quick"), new TestProtocol("quick")))
        {
        }

        rig.Queue.Snapshot().Should().BeEmpty();
    }
}
