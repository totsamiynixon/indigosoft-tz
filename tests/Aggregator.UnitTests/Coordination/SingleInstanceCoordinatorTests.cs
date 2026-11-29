using System.Diagnostics;
using Aggregator.Coordination.Core;
using Aggregator.Coordination.InProcess;
using Aggregator.UnitTests.Coordination.Fakes;
using AwesomeAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;

namespace Aggregator.UnitTests.Coordination;

public sealed class SingleInstanceCoordinatorTests
{
    private static readonly string[] Providers = ["p1", "p2", "p3"];

    private readonly Journal _journal = new();
    private readonly CoordinationOptions _options = new() { InstanceId = "solo", HandoverTimeout = TimeSpan.FromSeconds(10) };
    private readonly FakeTimeProvider _time = new();

    private SingleInstanceCoordinator Create() => new(Microsoft.Extensions.Options.Options.Create(_options), _time, NullLogger<SingleInstanceCoordinator>.Instance);

    [Fact]
    public async Task Owns_every_provider_and_stops_them_all_on_cancellation()
    {
        var coordinator = Create();
        var handler = new RecordingHandler("solo", _journal);
        using var cts = new CancellationTokenSource();

        var run = coordinator.RunAsync(Providers, handler, cts.Token);
        await Eventually(() => coordinator.Owned.Count == Providers.Length);
        await cts.CancelAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(10));

        coordinator.Owned.Should().BeEmpty();
        _journal.Lines.Where(l => l.Contains(":start:")).Should().HaveCount(3);
        _journal.Lines.Where(l => l.Contains(":stop:")).Should().HaveCount(3);
    }

    [Fact]
    public async Task A_failing_stop_does_not_stop_the_others_or_throw()
    {
        var coordinator = Create();
        var handler = new RecordingHandler("solo", _journal)
        {
            OnStop = (id, _) => id == "p1" ? throw new InvalidOperationException("boom") : Task.CompletedTask,
        };
        using var cts = new CancellationTokenSource();
        var run = coordinator.RunAsync(Providers, handler, cts.Token);
        await Eventually(() => coordinator.Owned.Count == Providers.Length);

        await cts.CancelAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(10));

        _journal.Lines.Where(l => l.Contains(":stop:")).Should().HaveCount(3);
        coordinator.Owned.Should().BeEmpty();
    }

    [Fact]
    public async Task A_provider_that_fails_to_start_leaves_other_providers_running()
    {
        var coordinator = Create();
        var handler = new RecordingHandler("solo", _journal)
        {
            OnStart = id => id == "p2" ? throw new InvalidOperationException("boom") : Task.CompletedTask,
        };

        using var cts = new CancellationTokenSource();
        var run = coordinator.RunAsync(Providers, handler, cts.Token);
        await Eventually(() => coordinator.Owned.Count == 2);
        coordinator.Owned.Should().BeEquivalentTo("p1", "p3");
        await cts.CancelAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(10));
        _journal.Lines.Should().Contain("solo:stop:p1");
        coordinator.Owned.Should().BeEmpty();
    }

    private static async Task Eventually(Func<bool> condition)
    {
        var deadline = Stopwatch.StartNew();
        while (!condition())
        {
            deadline.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(10));
            await Task.Yield();
        }
    }
}
