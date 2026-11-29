using System.Net.WebSockets;
using System.Net;
using Aggregator.Core;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.UnitTests.Ingestion.Reading.Fakes;
using AwesomeAssertions;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;

namespace Aggregator.UnitTests.Ingestion.Reading;

/// <summary>Connection life of one provider: reconnect, handshake refusals, hung sockets, framing.</summary>
public sealed class ProviderReaderConnectionTests
{
    private static TimeSpan Ms(double ms) => TimeSpan.FromMilliseconds(ms);

    private static ProviderOptionsBuilder For(string id) => new(id);

    [Fact]
    public async Task Reconnects_many_times_with_growing_backoff_and_resets_it_only_after_a_stable_connection()
    {
        var provider = For("reconnect");
        provider.Options.IdleTimeout = TimeSpan.FromMinutes(10);
        var rig = new ReaderRig();
        var shortLived = new ScriptedSocket();
        var stable = new ScriptedSocket();
        rig.Connector.Script(
            "reconnect",
            Connect.Status(HttpStatusCode.ServiceUnavailable),
            Connect.Status(HttpStatusCode.ServiceUnavailable),
            Connect.Status(HttpStatusCode.ServiceUnavailable),
            Connect.Status(HttpStatusCode.ServiceUnavailable),
            Connect.To(shortLived),
            Connect.To(stable));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        foreach (var backoff in new[] { 500, 1000, 2000, 4000 })
        {
            await rig.Time.FireAsync(Ms(backoff));
        }

        await rig.Time.WaitForTimerAsync(provider.Options.IdleTimeout);
        rig.Time.Advance(TimeSpan.FromSeconds(1));
        shortLived.ServerClose(WebSocketCloseStatus.EndpointUnavailable);

        // A 1 s connection is not stable: the backoff keeps growing instead of starting over at 500 ms.
        await rig.Time.FireAsync(Ms(8000));
        await rig.Time.WaitForTimerAsync(provider.Options.IdleTimeout);
        rig.Time.Advance(TimeSpan.FromSeconds(31));
        stable.ServerClose(WebSocketCloseStatus.EndpointUnavailable);

        // A 31 s connection is: the next attempt is back at the base delay.
        await rig.Time.FireAsync(Ms(500));
        await ReadKit.EventuallyAsync(() => rig.Connector.Attempts("reconnect") == 7, "the seventh connect attempt");
        shortLived.Disposed.Should().BeTrue();
        stable.Disposed.Should().BeTrue();
    }

    [Fact]
    public async Task A_refused_connection_is_retried_after_the_base_delay()
    {
        var provider = For("refused");
        var rig = new ReaderRig();
        var socket = new ScriptedSocket().Text("tick r1 - -");
        rig.Connector.Script("refused", Connect.Refused(), Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        await rig.Time.FireAsync(Ms(500));

        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("r1");
    }

    [Fact]
    public async Task A_hung_handshake_is_cut_after_the_connect_timeout_and_retried()
    {
        var provider = For("hung-connect");
        var rig = new ReaderRig();
        var socket = new ScriptedSocket().Text("tick h1 - -");
        rig.Connector.Script("hung-connect", Connect.Hang(), Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        await rig.Time.FireAsync(TimeSpan.FromSeconds(5));
        await rig.Time.FireAsync(Ms(500));

        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("h1");
        rig.Log.Logged(114).Should().BeTrue("the failed attempt is logged");
    }

    [Fact]
    public async Task Rate_limiting_waits_at_least_the_retry_after_value()
    {
        var provider = For("rate-limited");
        var rig = new ReaderRig();
        rig.Connector.Script("rate-limited", Connect.Status(HttpStatusCode.TooManyRequests, TimeSpan.FromSeconds(20)), Connect.Hang());
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        await rig.Time.WaitForTimerAsync(TimeSpan.FromSeconds(20));
        rig.Time.Advance(TimeSpan.FromSeconds(19));
        await Task.Yield();
        rig.Connector.Attempts("rate-limited").Should().Be(1, "the server asked for 20 s");

        rig.Time.Advance(TimeSpan.FromSeconds(1));
        await ReadKit.EventuallyAsync(() => rig.Connector.Attempts("rate-limited") == 2, "the retry after Retry-After");
    }

    [Theory]
    [InlineData(HttpStatusCode.Unauthorized)]
    [InlineData(HttpStatusCode.Forbidden)]
    public async Task Refused_credentials_back_off_to_the_maximum_and_flag_the_provider_for_a_human(HttpStatusCode status)
    {
        var id = $"credentials-{(int)status}";
        var provider = For(id);
        var rig = new ReaderRig();
        using var needsAttention = new MetricCollector<long>(AggregatorTelemetry.NeedsAttention);
        rig.Connector.Script(id, Connect.Status(status), Connect.Hang());
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        await rig.Time.WaitForTimerAsync(TimeSpan.FromSeconds(30));

        needsAttention.Total(id).Should().Be(1);
        rig.Log.Logged(115).Should().BeTrue("an error is logged for the operator");
        rig.Connector.Attempts(id).Should().Be(1, "no hammering");
    }

    [Fact]
    public async Task A_fatal_provider_notice_ends_the_session_and_flags_the_provider()
    {
        var provider = For("fatal-notice");
        var rig = new ReaderRig();
        using var needsAttention = new MetricCollector<long>(AggregatorTelemetry.NeedsAttention);
        var socket = new ScriptedSocket().Text("fatal");
        rig.Connector.Script("fatal-notice", Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        await rig.Time.WaitForTimerAsync(TimeSpan.FromSeconds(30));

        needsAttention.Total("fatal-notice").Should().Be(1);
        await ReadKit.EventuallyAsync(() => socket.Disposed, "the socket of the failed session to be released");
    }

    [Fact]
    public async Task A_non_fatal_notice_is_logged_and_the_connection_lives()
    {
        var provider = For("notice");
        var rig = new ReaderRig();
        var socket = new ScriptedSocket().Text("notice").Text("tick n1 - -");
        rig.Connector.Script("notice", Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("n1");
        rig.Log.Logged(112).Should().BeTrue();
        rig.Connector.Attempts("notice").Should().Be(1);
    }

    [Theory]
    [InlineData(WebSocketCloseStatus.NormalClosure)]
    [InlineData(WebSocketCloseStatus.EndpointUnavailable)]
    [InlineData(WebSocketCloseStatus.PolicyViolation)]
    [InlineData(WebSocketCloseStatus.InternalServerError)]
    public async Task Whatever_close_code_the_server_uses_the_reader_logs_it_and_reconnects(WebSocketCloseStatus code)
    {
        var id = $"close-{(int)code}";
        var provider = For(id);
        var rig = new ReaderRig();
        var first = new ScriptedSocket().ServerClose(code, "bye");
        var second = new ScriptedSocket().Text("tick after-close - -");
        rig.Connector.Script(id, Connect.To(first), Connect.To(second));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        await rig.Time.FireAsync(Ms(500));

        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("after-close");
        rig.Log.Logged(110).Should().BeTrue("the close code is logged");
        first.Disposed.Should().BeTrue();
    }

    [Fact]
    public async Task A_silent_socket_is_aborted_after_the_idle_timeout_counted_as_a_stall_and_replaced()
    {
        var provider = For("idle");
        var rig = new ReaderRig();
        using var stalls = new MetricCollector<long>(AggregatorTelemetry.Stalls);
        var hung = new ScriptedSocket();
        var healthy = new ScriptedSocket().Text("tick i1 - -");
        rig.Connector.Script("idle", Connect.To(hung), Connect.To(healthy));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        await rig.Time.FireAsync(provider.Options.IdleTimeout);
        await rig.Time.FireAsync(Ms(500));

        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("i1");
        stalls.Total("idle").Should().Be(1);
        hung.Disposed.Should().BeTrue();
    }

    [Fact]
    public async Task Any_frame_including_a_heartbeat_restarts_the_idle_timer()
    {
        var provider = For("heartbeat");
        var rig = new ReaderRig();
        var socket = new ScriptedSocket();
        rig.Connector.Script("heartbeat", Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);
        await rig.Time.WaitForTimerAsync(provider.Options.IdleTimeout);

        rig.Time.Advance(TimeSpan.FromSeconds(9));
        socket.Text("hb");
        await ReadKit.EventuallyAsync(() => socket.PendingFrames == 0, "the heartbeat to be read");
        await rig.Time.WaitForTimerAsync(provider.Options.IdleTimeout);
        rig.Time.Advance(TimeSpan.FromSeconds(9));

        rig.Connector.Attempts("heartbeat").Should().Be(1, "18 s passed but only 9 s since the last frame");
        socket.Disposed.Should().BeFalse();

        rig.Time.Advance(TimeSpan.FromSeconds(1));
        await ReadKit.EventuallyAsync(() => socket.Disposed, "the stalled socket to be dropped after 10 s of silence");
    }

    [Fact]
    public async Task A_slow_consumer_is_not_mistaken_for_a_stalled_provider()
    {
        var provider = For("slow-consumer");
        var rig = new ReaderRig(queueCapacity: 1, configure: o => o.BackfillLiveBufferCapacity = 1);
        var socket = new ScriptedSocket();
        for (var i = 1; i <= 6; i++)
        {
            socket.Text($"tick s{i} - -");
        }

        rig.Connector.Script("slow-consumer", Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);
        await ReadKit.EventuallyAsync(() => socket.PendingFrames == 2, "the pipeline to fill up");

        rig.Time.Advance(TimeSpan.FromMinutes(5));

        rig.Connector.Attempts("slow-consumer").Should().Be(1, "time spent blocked on a full queue is not idle time");
        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("s1");
    }

    [Fact]
    public async Task A_message_split_into_several_frames_is_reassembled()
    {
        var provider = For("fragments");
        var rig = new ReaderRig();
        var socket = new ScriptedSocket().Text("tick frag", endOfMessage: false).Text("mented -", endOfMessage: false).Text(" -");
        rig.Connector.Script("fragments", Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("fragmented");
    }

    [Fact]
    public async Task A_message_over_the_limit_is_not_buffered_but_quarantined_as_a_marker_and_the_connection_is_closed_with_1009()
    {
        var provider = For("oversized");
        provider.Options.MaxMessageBytes = 64;
        var rig = new ReaderRig();
        var huge = new ScriptedSocket()
            .Raw(new byte[40], WebSocketMessageType.Text, endOfMessage: false)
            .Raw(new byte[40], WebSocketMessageType.Text, endOfMessage: false)
            .Raw(new byte[40], WebSocketMessageType.Text);
        var next = new ScriptedSocket().Text("tick after-oversized - -");
        rig.Connector.Script("oversized", Connect.To(huge), Connect.To(next));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        var marker = (await rig.Queue.TakeAsync(1)).Single();
        await rig.Time.FireAsync(Ms(500));
        var after = (await rig.Queue.TakeAsync(1)).Single();

        marker.Record.Should().BeNull();
        marker.Rejection!.ReasonCode.Should().Be(RejectReasonCodes.Oversized);
        marker.Rejection.RawPayload.Should().Contain("64").And.NotContain("\0", "the oversized payload itself is never kept");
        huge.LocalCloseStatus.Should().Be(WebSocketCloseStatus.MessageTooBig);
        after.Record!.TradeId.Should().Be("after-oversized");
    }

    [Fact]
    public async Task A_message_exactly_at_the_limit_is_accepted()
    {
        var provider = For("at-limit");
        var text = "tick at-limit - -";
        provider.Options.MaxMessageBytes = text.Length;
        var rig = new ReaderRig();
        rig.Connector.Script("at-limit", Connect.To(new ScriptedSocket().Text(text)));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("at-limit");
    }

    [Fact]
    public async Task A_binary_frame_is_quarantined_and_the_connection_lives()
    {
        var provider = For("binary");
        var rig = new ReaderRig();
        var socket = new ScriptedSocket().Raw([1, 2, 3], WebSocketMessageType.Binary).Text("tick b1 - -");
        rig.Connector.Script("binary", Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        var items = await rig.Queue.TakeAsync(2);

        items[0].Rejection!.ReasonCode.Should().Be(RejectReasonCodes.Malformed);
        items[1].Record!.TradeId.Should().Be("b1");
        rig.Connector.Attempts("binary").Should().Be(1);
    }

    [Fact]
    public async Task Invalid_utf8_is_quarantined_and_the_connection_lives()
    {
        var provider = For("utf8");
        var rig = new ReaderRig();
        var socket = new ScriptedSocket().Raw([0xFF, 0xFE, 0xFD], WebSocketMessageType.Text).Text("tick u1 - -");
        rig.Connector.Script("utf8", Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        var items = await rig.Queue.TakeAsync(2);

        items[0].Rejection!.ReasonCode.Should().Be(RejectReasonCodes.Malformed);
        items[0].Rejection!.Reason.Should().Contain("UTF-8");
        items[1].Record!.TradeId.Should().Be("u1");
        rig.Connector.Attempts("utf8").Should().Be(1);
    }

    [Fact]
    public async Task A_message_the_protocol_calls_malformed_is_quarantined_with_the_protocols_reason()
    {
        var provider = For("malformed");
        var rig = new ReaderRig();
        var socket = new ScriptedSocket().Text("garbage").Text("tick m1 - -");
        rig.Connector.Script("malformed", Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        var items = await rig.Queue.TakeAsync(2);

        items[0].Rejection!.ReasonCode.Should().Be(RejectReasonCodes.SchemaViolation);
        items[0].Rejection!.RawPayload.Should().Be("garbage");
        items[1].Record!.TradeId.Should().Be("m1");
    }

    [Fact]
    public async Task An_application_ping_is_answered_with_the_protocols_reply_and_subscribe_is_sent_first()
    {
        var provider = For("ping");
        var rig = new ReaderRig();
        var socket = new ScriptedSocket().Text("ping");
        rig.Connector.Script("ping", Connect.To(socket));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        await ReadKit.EventuallyAsync(() => socket.Sent.Count == 2, "subscribe and the pong");

        socket.Sent.Should().Equal("sub", "pong");
    }

    [Fact]
    public async Task A_socket_error_mid_stream_is_survived_by_reconnecting()
    {
        var provider = For("socket-error");
        var rig = new ReaderRig();
        var broken = new ScriptedSocket().ServerFail(new WebSocketException(WebSocketError.ConnectionClosedPrematurely));
        var healthy = new ScriptedSocket().Text("tick e1 - -");
        rig.Connector.Script("socket-error", Connect.To(broken), Connect.To(healthy));
        await using var reader = rig.Start(provider.Options, provider.Protocol);

        await rig.Time.FireAsync(Ms(500));

        (await rig.Queue.TakeAsync(1)).TradeIds().Should().Equal("e1");
        broken.Disposed.Should().BeTrue();
    }
}
