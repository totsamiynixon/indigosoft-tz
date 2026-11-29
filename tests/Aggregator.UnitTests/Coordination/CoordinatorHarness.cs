using System.Diagnostics;
using Aggregator.Coordination.Core;
using Aggregator.Coordination.Postgres;
using Aggregator.UnitTests.Coordination.Fakes;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;

namespace Aggregator.UnitTests.Coordination;

/// <summary>One fake-time-driven <see cref="PostgresAdvisoryLockCoordinator"/> with its fake database pieces.</summary>
internal sealed class CoordinatorHarness : IAsyncDisposable
{
    private readonly CancellationTokenSource _cts = new();
    private readonly string[] _providers;
    private Task? _run;

    public CoordinatorHarness(string owner, string[] providers, FakeLockWorld world, FakeTimeProvider? time = null, TimeSpan? stabilization = null)
    {
        _providers = providers;
        World = world;
        Time = time ?? new FakeTimeProvider();
        Options = new CoordinationOptions
        {
            InstanceId = owner,
            HandoverTimeout = TimeSpan.FromSeconds(10),
        };
        Postgres = new PostgresCoordinationOptions { CycleInterval = TimeSpan.FromSeconds(5), StabilizationWindow = stabilization ?? TimeSpan.FromSeconds(15) };
        Locks = new FakeLockFactory(owner, world);
        Directory = new FakeDirectory();
        Handler = new RecordingHandler(owner, world.Journal);
        Coordinator = new PostgresAdvisoryLockCoordinator(Options, Postgres, Locks, Directory, Time, NullLogger<PostgresAdvisoryLockCoordinator>.Instance);
    }

    private PostgresCoordinationOptions Postgres { get; }

    public FakeLockWorld World { get; }

    public FakeTimeProvider Time { get; }

    public CoordinationOptions Options { get; }

    public FakeLockFactory Locks { get; }

    public FakeDirectory Directory { get; }

    public RecordingHandler Handler { get; }

    public PostgresAdvisoryLockCoordinator Coordinator { get; }

    public Task RunTask => _run ?? throw new InvalidOperationException("Not started.");

    /// <summary>Starts the loop and waits for its first cycle.</summary>
    public async Task StartAsync()
    {
        _run = Coordinator.RunAsync(_providers, Handler, _cts.Token);
        await WaitForCyclesAsync(1);
    }

    /// <summary>Advances time by one cycle interval and waits until the directory is polled.</summary>
    public async Task StepAsync()
    {
        var target = Directory.Polls + 1;
        Time.Advance(Postgres.CycleInterval);
        await WaitForCyclesAsync(target);
    }

    public async Task StepAsync(int cycles)
    {
        for (var i = 0; i < cycles; i++)
        {
            await StepAsync();
        }
    }

    public async Task StopAsync()
    {
        await _cts.CancelAsync();
        if (_run is not null)
        {
            await _run.WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        _cts.Dispose();
    }

    private async Task WaitForCyclesAsync(long cycles)
    {
        var deadline = Stopwatch.StartNew();
        while (Directory.Polls < cycles)
        {
            if (_run is { IsFaulted: true })
            {
                await _run;
            }

            if (deadline.Elapsed > TimeSpan.FromSeconds(10))
            {
                throw new TimeoutException($"Cycle {cycles} did not poll the directory.");
            }

            await Task.Yield();
        }
    }
}
