using Aggregator.Core;
using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.UnitTests.Ingestion.Reading.Fakes;
using AwesomeAssertions;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;

namespace Aggregator.UnitTests.Ingestion.Reading;

/// <summary>What the reader does with the content of the stream: sequence, gaps, backfill, resume, deduplication.</summary>
public sealed class ProviderReaderSequenceTests
{
    private static TimeSpan Ms(double ms) => TimeSpan.FromMilliseconds(ms);

    private static (ReaderRig Rig, ProviderOptions Options) Start(string id, ScriptedSocket socket, Action<ReaderRig>? arrange = null)
    {
        var rig = new ReaderRig();
        rig.Connector.Script(id, Connect.To(socket));
        arrange?.Invoke(rig);
        return (rig, ReadKit.Options(id, o => o.IdleTimeout = TimeSpan.FromHours(1)));
    }

    [Fact]
    public async Task A_new_epoch_resets_sequence_tracking_without_a_false_gap()
    {
        var socket = new ScriptedSocket().Text("tick a 1 1").Text("tick b 1 2").Text("tick c 2 1").Text("tick d 2 2");
        var (rig, options) = Start("epoch", socket);
        using var gaps = new MetricCollector<long>(AggregatorTelemetry.SeqGaps);
        await using var reader = rig.Start(options, new TestProtocol("epoch"));

        var items = await rig.Queue.TakeAsync(4);

        items.TradeIds().Should().Equal("a", "b", "c", "d");
        items.Select(i => (i.Epoch, i.Seq)).Should().Equal((1L, 1L), (1L, 2L), (2L, 1L), (2L, 2L));
        gaps.Total("epoch").Should().Be(0);
        rig.Log.Logged(132).Should().BeTrue("the epoch change is logged");
    }

    [Fact]
    public async Task A_gap_is_filled_from_the_backfill_in_order_while_live_records_wait_in_the_buffer()
    {
        var socket = new ScriptedSocket().Text("tick l1 1 1");
        var backfill = new FakeBackfillClient("gap").Has(1, 2, 3, 4);
        var (rig, options) = Start("gap", socket);
        using var gaps = new MetricCollector<long>(AggregatorTelemetry.SeqGaps);
        using var backfilled = new MetricCollector<long>(AggregatorTelemetry.Backfilled);
        using var lost = new MetricCollector<long>(AggregatorTelemetry.SeqLost);
        await using var reader = rig.Start(options, new TestProtocol("gap", hasBackfill: true), backfill);
        await ReadKit.EventuallyAsync(() => rig.Queue.Count == 1, "the first record");
        backfill.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        socket.Text("tick l5 1 5");
        await ReadKit.EventuallyAsync(() => backfill.Calls.Count == 1, "the backfill request");
        socket.Text("tick l6 1 6").Text("tick l7 1 7");
        await ReadKit.EventuallyAsync(() => socket.PendingFrames == 0, "live frames to be read into the buffer");

        rig.Queue.Count.Should().Be(1, "live records must not overtake the missing range");
        backfill.Gate.SetResult();

        var items = await rig.Queue.TakeAsync(7);
        items.TradeIds().Should().Equal("l1", "bf-2", "bf-3", "bf-4", "l5", "l6", "l7");
        backfill.Calls.Should().Equal(2L);
        gaps.Total("gap").Should().Be(1);
        backfilled.Total("gap").Should().Be(3);
        lost.Total("gap").Should().Be(0);
    }

    [Fact]
    public async Task A_gap_older_than_the_provider_retention_is_counted_as_lost_and_the_retained_part_is_still_fetched()
    {
        var socket = new ScriptedSocket().Text("tick l1 1 1").Text("tick l10 1 10");
        var backfill = new FakeBackfillClient("retention").Has(1, 6, 7, 8, 9);
        backfill.OldestAvailableSeq = 6;
        var (rig, options) = Start("retention", socket);
        using var lost = new MetricCollector<long>(AggregatorTelemetry.SeqLost);
        await using var reader = rig.Start(options, new TestProtocol("retention", hasBackfill: true), backfill);

        var items = await rig.Queue.TakeAsync(6);

        items.TradeIds().Should().Equal("l1", "bf-6", "bf-7", "bf-8", "bf-9", "l10");
        lost.Total("retention").Should().Be(4, "sequences 2..5 are gone");
        rig.Log.Logged(134).Should().BeTrue("the lost range is logged as an error");
    }

    [Fact]
    public async Task A_failing_backfill_is_retried_with_growing_backoff_until_it_works()
    {
        var socket = new ScriptedSocket().Text("tick l1 1 1").Text("tick l4 1 4");
        var backfill = new FakeBackfillClient("backfill-retry").Has(1, 2, 3);
        backfill.Failures.Enqueue(new BackfillException("HTTP 503", 503));
        backfill.Failures.Enqueue(new BackfillException("timeout"));
        var (rig, options) = Start("backfill-retry", socket);
        using var lost = new MetricCollector<long>(AggregatorTelemetry.SeqLost);
        await using var reader = rig.Start(options, new TestProtocol("backfill-retry", hasBackfill: true), backfill);

        await rig.Time.FireAsync(Ms(500));
        await rig.Time.FireAsync(Ms(1000));

        (await rig.Queue.TakeAsync(4)).TradeIds().Should().Equal("l1", "bf-2", "bf-3", "l4");
        backfill.Calls.Should().Equal(2L, 2L, 2L);
        lost.Total("backfill-retry").Should().Be(0);
        rig.Log.Logged(135).Should().BeTrue();
    }

    [Fact]
    public async Task A_rate_limited_backfill_waits_at_least_the_retry_after_value()
    {
        var socket = new ScriptedSocket().Text("tick l1 1 1").Text("tick l3 1 3");
        var backfill = new FakeBackfillClient("backfill-429").Has(1, 2);
        backfill.Failures.Enqueue(new BackfillException("HTTP 429", 429, TimeSpan.FromSeconds(20)));
        var (rig, options) = Start("backfill-429", socket);
        await using var reader = rig.Start(options, new TestProtocol("backfill-429", hasBackfill: true), backfill);

        await rig.Time.FireAsync(TimeSpan.FromSeconds(20));

        (await rig.Queue.TakeAsync(3)).TradeIds().Should().Equal("l1", "bf-2", "l3");
    }

    [Fact]
    public async Task Transient_backfill_failures_leave_the_gap_open_until_the_page_arrives()
    {
        var socket = new ScriptedSocket().Text("tick l1 1 1").Text("tick l5 1 5");
        var backfill = new FakeBackfillClient("backfill-dead").Has(1, 2, 3, 4);
        for (var i = 0; i < 5; i++)
        {
            backfill.Failures.Enqueue(new BackfillException("HTTP 500", 500));
        }

        var (rig, options) = Start("backfill-dead", socket);
        using var lost = new MetricCollector<long>(AggregatorTelemetry.SeqLost);
        await using var reader = rig.Start(options, new TestProtocol("backfill-dead", hasBackfill: true), backfill);

        foreach (var backoff in new[] { 500, 1000, 2000, 4000, 8000 })
        {
            await rig.Time.FireAsync(Ms(backoff));
        }

        socket.Text("tick l6 1 6");
        (await rig.Queue.TakeAsync(6)).TradeIds().Should().Equal("l1", "bf-2", "bf-3", "bf-4", "l5", "l6");
        lost.Total("backfill-dead").Should().Be(0);
        backfill.Calls.Should().HaveCount(6);
    }

    [Fact]
    public async Task Without_a_backfill_a_gap_is_counted_and_the_stream_continues()
    {
        var socket = new ScriptedSocket().Text("tick b1 7 1").Text("tick b4 7 4").Text("tick b5 7 5");
        var (rig, options) = Start("no-backfill", socket);
        using var gaps = new MetricCollector<long>(AggregatorTelemetry.SeqGaps);
        using var lost = new MetricCollector<long>(AggregatorTelemetry.SeqLost);
        await using var reader = rig.Start(options, new TestProtocol("no-backfill", hasSequence: true, hasBackfill: false));

        (await rig.Queue.TakeAsync(3)).TradeIds().Should().Equal("b1", "b4", "b5");
        gaps.Total("no-backfill").Should().Be(1);
        lost.Total("no-backfill").Should().Be(2);
    }

    [Fact]
    public async Task A_restart_resumes_from_the_stored_checkpoint_forwards_the_replayed_record_and_backfills_what_was_missed()
    {
        var socket = new ScriptedSocket().Text("tick old 1 9").Text("tick l14 1 14");
        var backfill = new FakeBackfillClient("resume").Has(1, 11, 12, 13);
        var (rig, options) = Start("resume", socket, r => r.Ticks.Checkpoints["resume"] = new SequenceCheckpoint(1, 10));
        await using var reader = rig.Start(options, new TestProtocol("resume", hasBackfill: true), backfill);

        (await rig.Queue.TakeAsync(5)).TradeIds().Should().Equal("old", "bf-11", "bf-12", "bf-13", "l14");
        backfill.Calls.Should().Equal(11L);
        rig.Log.Logged(130).Should().BeTrue("the resume position is logged");
    }

    [Fact]
    public async Task A_checkpoint_that_cannot_be_read_is_retried_with_backoff_before_connecting()
    {
        var socket = new ScriptedSocket().Text("tick c1 1 1");
        var (rig, options) = Start("checkpoint-retry", socket);
        rig.Ticks.Failures.Enqueue(new InvalidOperationException("database is down"));
        await using var reader = rig.Start(options, new TestProtocol("checkpoint-retry"));

        await rig.Time.WaitForTimerAsync(Ms(500));
        rig.Connector.Attempts("checkpoint-retry").Should().Be(0, "no data may be read without knowing where to resume");
        rig.Time.Advance(Ms(500));

        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("c1");
        rig.Ticks.Queries.Should().Be(2);
        rig.Log.Logged(131).Should().BeTrue();
    }

    [Fact]
    public async Task A_provider_without_sequence_never_asks_for_a_checkpoint()
    {
        var socket = new ScriptedSocket().Text("tick g1 - -");
        var (rig, options) = Start("gamma-like", socket);
        await using var reader = rig.Start(options, new TestProtocol("gamma-like", hasSequence: false));

        await rig.Queue.TakeAsync(1);

        rig.Ticks.Queries.Should().Be(0);
    }

    [Fact]
    public async Task An_item_that_cannot_be_processed_is_logged_and_does_not_stop_the_reader_or_the_connection()
    {
        var socket = new ScriptedSocket().Text("tick f1 - -").Text("tick f2 - -");
        var (rig, options) = Start("item-failure", socket, r => r.Queue.EnqueueFailures.Enqueue(new InvalidOperationException("queue bug")));
        await using var reader = rig.Start(options, new TestProtocol("item-failure", hasSequence: false));

        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("f2");
        rig.Log.Logged(140).Should().BeTrue();
        rig.Connector.Attempts("item-failure").Should().Be(1);
    }
}
