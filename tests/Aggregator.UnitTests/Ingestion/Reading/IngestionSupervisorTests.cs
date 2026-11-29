using Aggregator.Ingestion.Reading;
using Aggregator.UnitTests.Ingestion.Reading.Fakes;
using AwesomeAssertions;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Options;

namespace Aggregator.UnitTests.Ingestion.Reading;

public sealed class IngestionSupervisorTests
{
    private readonly FakeLoopFactory _factory = new();
    private readonly FakeLogger<IngestionSupervisor> _log = new();
    private readonly IngestionSupervisor _supervisor;

    public IngestionSupervisorTests()
    {
        var providers = new ProvidersOptions { ReadKit.Options("a"), ReadKit.Options("b") };
        _supervisor = new IngestionSupervisor(Options.Create(providers), _factory, _log);
    }

    [Fact]
    public async Task Start_returns_while_the_loop_keeps_running_in_the_background()
    {
        await _supervisor.StartAsync("a", CancellationToken.None);

        var loop = _factory.Loop("a");
        await loop.Started.WaitAsync(TimeSpan.FromSeconds(10));
        loop.Completed.Should().BeFalse();

        await _supervisor.StopGracefullyAsync("a", CancellationToken.None);
    }

    [Fact]
    public async Task Starting_twice_runs_one_loop()
    {
        await _supervisor.StartAsync("a", CancellationToken.None);
        await _supervisor.StartAsync("a", CancellationToken.None);

        _factory.CreatedCount("a").Should().Be(1);

        await _supervisor.StopGracefullyAsync("a", CancellationToken.None);
    }

    [Fact]
    public async Task Starting_an_unconfigured_provider_is_an_error()
    {
        var act = () => _supervisor.StartAsync("nobody", CancellationToken.None);

        await act.Should().ThrowAsync<ArgumentException>().WithMessage("*nobody*");
    }

    [Fact]
    public async Task Stop_asks_the_loop_to_stop_and_returns_only_after_it_has_flushed_and_finished()
    {
        await _supervisor.StartAsync("a", CancellationToken.None);
        var loop = _factory.Loop("a");
        loop.FlushGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await loop.Started.WaitAsync(TimeSpan.FromSeconds(10));

        var stopping = _supervisor.StopGracefullyAsync("a", CancellationToken.None);
        await ReadKit.EventuallyAsync(() => loop.StopRequested, "the stop signal");

        stopping.IsCompleted.Should().BeFalse("the loop is still flushing");
        loop.AbortRequested.Should().BeFalse("a graceful stop is not an abort");

        loop.FlushGate.SetResult();
        await stopping.WaitAsync(TimeSpan.FromSeconds(10));
        loop.Completed.Should().BeTrue("nothing may still be reading after Stop returned");
    }

    [Fact]
    public async Task When_the_handover_deadline_passes_the_loop_is_aborted_and_stop_still_returns()
    {
        await _supervisor.StartAsync("a", CancellationToken.None);
        var loop = _factory.Loop("a");
        loop.FlushGate = new TaskCompletionSource();
        await loop.Started.WaitAsync(TimeSpan.FromSeconds(10));
        using var deadline = new CancellationTokenSource();

        var stopping = _supervisor.StopGracefullyAsync("a", deadline.Token);
        await ReadKit.EventuallyAsync(() => loop.StopRequested, "the stop signal");
        await deadline.CancelAsync();

        await stopping.WaitAsync(TimeSpan.FromSeconds(10));
        loop.AbortRequested.Should().BeTrue();
        loop.Completed.Should().BeTrue();
    }

    [Fact]
    public async Task Stopping_something_that_never_started_or_already_stopped_does_nothing()
    {
        await _supervisor.StopGracefullyAsync("a", CancellationToken.None);

        await _supervisor.StartAsync("a", CancellationToken.None);
        await _supervisor.StopGracefullyAsync("a", CancellationToken.None);
        await _supervisor.StopGracefullyAsync("a", CancellationToken.None);

        _factory.Loop("a").StopCount.Should().Be(1);
    }

    [Fact]
    public async Task Concurrent_stops_both_wait_for_the_one_loop()
    {
        await _supervisor.StartAsync("a", CancellationToken.None);
        var loop = _factory.Loop("a");
        loop.FlushGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await loop.Started.WaitAsync(TimeSpan.FromSeconds(10));

        var first = _supervisor.StopGracefullyAsync("a", CancellationToken.None);
        var second = _supervisor.StopGracefullyAsync("a", CancellationToken.None);
        loop.FlushGate.SetResult();

        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(10));
        loop.Completed.Should().BeTrue();
    }

    [Fact]
    public async Task A_provider_can_be_started_again_after_it_was_stopped_with_a_fresh_loop()
    {
        await _supervisor.StartAsync("a", CancellationToken.None);
        await _supervisor.StopGracefullyAsync("a", CancellationToken.None);

        await _supervisor.StartAsync("a", CancellationToken.None);

        _factory.CreatedCount("a").Should().Be(2);
        await _supervisor.StopGracefullyAsync("a", CancellationToken.None);
    }

    [Fact]
    public async Task Providers_are_independent_stopping_one_leaves_the_other_running()
    {
        await _supervisor.StartAsync("a", CancellationToken.None);
        await _supervisor.StartAsync("b", CancellationToken.None);
        await _factory.Loop("b").Started.WaitAsync(TimeSpan.FromSeconds(10));

        await _supervisor.StopGracefullyAsync("a", CancellationToken.None);

        _factory.Loop("a").Completed.Should().BeTrue();
        _factory.Loop("b").Completed.Should().BeFalse();
        await _supervisor.StopGracefullyAsync("b", CancellationToken.None);
    }

    [Fact]
    public async Task Releasing_ownership_cancels_a_pending_restart()
    {
        _factory.Crash = new InvalidOperationException("reader bug");
        await _supervisor.StartAsync("a", CancellationToken.None);
        await ReadKit.EventuallyAsync(() => _log.Logged(104), "the crash to be logged");
        await _supervisor.StopGracefullyAsync("a", CancellationToken.None);
        Assert.Equal(1, _factory.CreatedCount("a"));
    }

    [Fact]
    public async Task A_crashed_reader_is_recreated_under_the_same_ownership()
    {
        _factory.Crash = new InvalidOperationException("reader bug");

        await _supervisor.StartAsync("a", CancellationToken.None);
        await ReadKit.EventuallyAsync(() => _log.Logged(104), "the crash to be logged");

        _factory.Crash = null;
        await ReadKit.EventuallyAsync(() => _factory.CreatedCount("a") == 2, "replacement reader");
        await _factory.Loop("a").Started.WaitAsync(TimeSpan.FromSeconds(5));
        await _supervisor.StopGracefullyAsync("a", CancellationToken.None);
        _factory.Loop("a").Completed.Should().BeTrue();
        _log.Collector.GetSnapshot().Single(r => r.Id.Id == 104).Exception.Should().BeOfType<InvalidOperationException>();
    }
}
