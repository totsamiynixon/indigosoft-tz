using System.Collections.Concurrent;
using Aggregator.Ingestion.Reading;
using Aggregator.Integrations.Core;
using Aggregator.UnitTests.Ingestion.Reading.Fakes;
using AwesomeAssertions;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Options;
using NSubstitute;

namespace Aggregator.UnitTests.Ingestion.Reading;

public sealed class IngestionHostedServiceTests
{
    private readonly ConcurrentQueue<string> _events = new();
    private readonly FakeIngestionQueue _queue = new();
    private readonly FakeCoordinator _coordinator;
    private IngestionSupervisor _handler = null!;

    public IngestionHostedServiceTests()
    {
        _coordinator = new FakeCoordinator(_events);
        _queue.OnComplete = () => _events.Enqueue("queue-completed");
    }

    private IngestionHostedService Service(params ProviderOptions[] providers)
    {
        var options = new ProvidersOptions();
        options.AddRange(providers);
        _handler = new IngestionSupervisor(Options.Create(options), Substitute.For<IProviderReaderFactory>(), new FakeLogger<IngestionSupervisor>());
        return new IngestionHostedService(
            Options.Create(options),
            [],
            _coordinator,
            _handler,
            _queue,
            new FakeLogger<IngestionHostedService>());
    }

    [Fact]
    public async Task Only_enabled_providers_are_given_to_the_coordinator_together_with_the_supervisor()
    {
        using var service = Service(ReadKit.Options("on-1"), ReadKit.Options("off", o => o.Enabled = false), ReadKit.Options("on-2"));

        await service.StartAsync(CancellationToken.None);
        await ReadKit.EventuallyAsync(() => _coordinator.Running, "the coordinator to run");

        _coordinator.ProviderIds.Should().Equal("on-1", "on-2");
        _coordinator.Handler.Should().BeSameAs(_handler);
        await service.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task The_queue_is_completed_only_after_the_coordinator_has_handed_every_provider_back()
    {
        using var service = Service(ReadKit.Options("p"));
        _coordinator.HandoverGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await service.StartAsync(CancellationToken.None);
        await ReadKit.EventuallyAsync(() => _coordinator.Running, "the coordinator to run");

        var stopping = service.StopAsync(CancellationToken.None);
        await ReadKit.EventuallyAsync(() => _coordinator.StopObserved, "the coordinator to see the shutdown");
        _queue.CompleteCalls.Should().Be(0, "readers may still be enqueueing during the hand-over");

        _coordinator.HandoverGate.SetResult();
        await stopping.WaitAsync(TimeSpan.FromSeconds(10));

        _events.Should().Equal("coordinator-finished", "queue-completed");
        _queue.CompleteCalls.Should().Be(1);
    }

    [Fact]
    public async Task A_coordinator_failure_still_completes_the_queue_so_the_writer_can_finish()
    {
        using var service = Service(ReadKit.Options("p"));
        _coordinator.Crash = new InvalidOperationException("lock database gone");

        await service.StartAsync(CancellationToken.None);
        await ReadKit.EventuallyAsync(() => _queue.CompleteCalls == 1, "the queue to be completed");

        var act = () => service.ExecuteTask!;
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("lock database gone");
    }

    [Fact]
    public async Task With_no_enabled_provider_the_coordinator_still_runs_until_shutdown()
    {
        using var service = Service(ReadKit.Options("off", o => o.Enabled = false));

        await service.StartAsync(CancellationToken.None);
        await ReadKit.EventuallyAsync(() => _coordinator.Running, "the coordinator to run");
        await service.StopAsync(CancellationToken.None);

        _coordinator.ProviderIds.Should().BeEmpty();
        _queue.CompleteCalls.Should().Be(1);
    }
}
