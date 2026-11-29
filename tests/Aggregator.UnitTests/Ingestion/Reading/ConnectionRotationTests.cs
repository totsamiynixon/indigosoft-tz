using System.Net.WebSockets;
using Aggregator.Core;
using Aggregator.UnitTests.Ingestion.Reading.Fakes;
using AwesomeAssertions;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;

namespace Aggregator.UnitTests.Ingestion.Reading;

/// <summary>Make-before-break replacement of the connection at 90% of the provider's maximum connection lifetime.</summary>
public sealed class ConnectionRotationTests
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(100);
    private static readonly TimeSpan RotateAt = TimeSpan.FromSeconds(90);

    private static Aggregator.Integrations.Core.ProviderOptions Options(string id) =>
        ReadKit.Options(id, o =>
        {
            o.MaxConnectionLifetime = Lifetime;
            o.IdleTimeout = TimeSpan.FromHours(1);
        });

    [Fact]
    public async Task The_second_connection_is_opened_at_90_percent_and_overlapping_records_reach_the_writer()
    {
        var rig = new ReaderRig();
        var old = new ScriptedSocket().Text("tick r1 1 1").Text("tick r2 1 2").Text("tick r3 1 3");
        var replacement = new ScriptedSocket();
        using var rotations = new MetricCollector<long>(AggregatorTelemetry.Rotations);
        rig.Connector.Script("rotate", Connect.To(old), Connect.To(replacement));
        await using var reader = rig.Start(Options("rotate"), new TestProtocol("rotate"));
        await ReadKit.EventuallyAsync(() => rig.Queue.Count == 3, "records of the first connection");

        await rig.Time.FireAsync(RotateAt);
        await ReadKit.EventuallyAsync(() => replacement.Sent.Count == 1, "the replacement to be subscribed");
        old.Text("tick r4 1 4");
        await ReadKit.EventuallyAsync(() => rig.Queue.Count == 4, "a record that arrived during the hand-over");
        replacement.Text("tick r3 1 3").Text("tick r4 1 4").Text("tick r5 1 5");

        var items = await rig.Queue.TakeAsync(7);
        await ReadKit.EventuallyAsync(() => old.Disposed, "the old connection to be retired");

        items.TradeIds().Should().Equal("r1", "r2", "r3", "r4", "r3", "r4", "r5");
        old.LocalCloseStatus.Should().Be(WebSocketCloseStatus.NormalClosure);
        replacement.Disposed.Should().BeFalse("the replacement is the live connection now");
        await ReadKit.EventuallyAsync(() => rotations.Total("rotate") == 1, "the completed rotation to be reported");
        rig.Connector.Attempts("rotate").Should().Be(2);
    }

    [Fact]
    public async Task Records_keep_flowing_on_the_old_connection_when_the_replacement_cannot_be_opened()
    {
        var rig = new ReaderRig();
        var old = new ScriptedSocket().Text("tick k1 1 1");
        using var rotations = new MetricCollector<long>(AggregatorTelemetry.Rotations);
        rig.Connector.Script("rotate-fail", Connect.To(old), Connect.Refused());
        await using var reader = rig.Start(Options("rotate-fail"), new TestProtocol("rotate-fail"));
        await ReadKit.EventuallyAsync(() => rig.Queue.Count == 1, "the first record");

        await rig.Time.FireAsync(RotateAt);
        await ReadKit.EventuallyAsync(() => rig.Log.Logged(121), "the failed rotation to be logged");
        old.Text("tick k2 1 2");

        (await rig.Queue.TakeAsync(2)).TradeIds().Should().Equal("k1", "k2");
        old.Disposed.Should().BeFalse();
        rotations.Total("rotate-fail").Should().Be(0);
        rig.Connector.Attempts("rotate-fail").Should().Be(2);
    }

    [Fact]
    public async Task A_provider_without_a_lifetime_limit_is_never_rotated()
    {
        var rig = new ReaderRig();
        var socket = new ScriptedSocket().Text("tick n1 1 1");
        rig.Connector.Script("no-rotation", Connect.To(socket));
        await using var reader = rig.Start(ReadKit.Options("no-rotation", o => o.IdleTimeout = TimeSpan.FromHours(1)), new TestProtocol("no-rotation"));
        await rig.Queue.TakeAsync(1);

        rig.Time.Advance(TimeSpan.FromDays(1));
        await Task.Yield();

        rig.Connector.Attempts("no-rotation").Should().Be(1);
    }

    [Fact]
    public async Task Stopping_during_the_hand_over_closes_both_connections()
    {
        var rig = new ReaderRig();
        var old = new ScriptedSocket();
        var replacement = new ScriptedSocket();
        rig.Connector.Script("rotate-stop", Connect.To(old), Connect.To(replacement));
        await using var reader = rig.Start(Options("rotate-stop"), new TestProtocol("rotate-stop"));
        await rig.Time.FireAsync(RotateAt);
        await ReadKit.EventuallyAsync(() => replacement.Sent.Count == 1, "the replacement to be subscribed");

        await reader.StopAsync();

        old.Disposed.Should().BeTrue();
        replacement.Disposed.Should().BeTrue();
    }
}
