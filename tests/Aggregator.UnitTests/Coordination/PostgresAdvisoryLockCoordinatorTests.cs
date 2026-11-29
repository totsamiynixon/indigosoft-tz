using System.Diagnostics;
using Aggregator.UnitTests.Coordination.Fakes;
using AwesomeAssertions;

namespace Aggregator.UnitTests.Coordination;

public sealed class PostgresAdvisoryLockCoordinatorTests
{
    private static readonly string[] Providers = ["p1", "p2", "p3", "p4"];

    [Fact]
    public async Task Handler_is_started_only_after_the_lock_is_held()
    {
        var world = new FakeLockWorld();
        await using var h = new CoordinatorHarness("a", Providers, world);

        await h.StartAsync();

        h.Coordinator.Owned.Should().BeEquivalentTo(Providers);
        foreach (var p in Providers)
        {
            world.Journal.IndexOf($"a:acquire:{p}").Should().BeGreaterThanOrEqualTo(0)
                .And.BeLessThan(world.Journal.IndexOf($"a:start:{p}"));
        }
    }

    [Fact]
    public async Task A_provider_held_by_somebody_else_is_never_started()
    {
        var world = new FakeLockWorld();
        world.TryTake("p1", "other");
        await using var h = new CoordinatorHarness("a", Providers, world);

        await h.StartAsync();

        h.Coordinator.Owned.Should().BeEquivalentTo("p2", "p3", "p4");
        world.Journal.Lines.Should().NotContain("a:start:p1");
    }

    [Fact]
    public async Task A_provider_that_fails_to_start_gives_its_lock_back()
    {
        var world = new FakeLockWorld();
        await using var h = new CoordinatorHarness("a", Providers, world);
        h.Handler.OnStart = id => id == "p1" ? throw new InvalidOperationException("boom") : Task.CompletedTask;

        await h.StartAsync();

        h.Coordinator.Owned.Should().BeEquivalentTo("p2", "p3", "p4");
        world.HolderOf("p1").Should().BeNull();
        world.Journal.Lines.Should().Contain("a:release:p1");
    }

    [Fact]
    public async Task Surplus_is_stopped_before_its_lock_is_released_once_the_membership_is_stable()
    {
        var world = new FakeLockWorld();
        await using var h = new CoordinatorHarness("a", Providers, world);
        await h.StartAsync();
        h.Directory.Count = 2;

        await h.StepAsync(2);
        h.Coordinator.Owned.Should().HaveCount(4, "the new instance has not been stable for the whole window yet");
        await h.StepAsync(3);

        h.Coordinator.Owned.Should().HaveCount(2);
        var handedOver = Providers.Except(h.Coordinator.Owned).ToList();
        handedOver.Should().HaveCount(2);
        foreach (var p in handedOver)
        {
            world.Journal.IndexOf($"a:stop:{p}").Should().BeGreaterThanOrEqualTo(0)
                .And.BeLessThan(world.Journal.IndexOf($"a:release:{p}"));
            world.HolderOf(p).Should().BeNull();
        }
    }

    [Fact]
    public async Task A_flapping_instance_does_not_move_providers()
    {
        var world = new FakeLockWorld();
        await using var h = new CoordinatorHarness("a", Providers, world);
        await h.StartAsync();

        for (var i = 0; i < 30; i++)
        {
            h.Directory.Count = i % 2 == 0 ? 2 : 1;
            await h.StepAsync();
        }

        h.Coordinator.Owned.Should().BeEquivalentTo(Providers);
        world.Journal.Lines.Should().NotContain(l => l.Contains(":stop:") || l.Contains(":release:"));
    }

    [Fact]
    public async Task Providers_are_reclaimed_as_soon_as_a_departed_instance_releases_its_locks()
    {
        var world = new FakeLockWorld();
        var goneToken = new object();
        world.TryTake("p3", "gone", goneToken);
        world.TryTake("p4", "gone", goneToken);
        await using var h = new CoordinatorHarness("a", Providers, world);
        h.Directory.Count = 2;
        await h.StartAsync();
        h.Coordinator.Owned.Should().HaveCount(2);

        world.Release("p3", goneToken);
        world.Release("p4", goneToken);
        h.Directory.Count = 1;
        await h.StepAsync();

        h.Coordinator.Owned.Should().BeEquivalentTo(Providers);
    }

    [Fact]
    public async Task Shutdown_stops_every_provider_before_releasing_its_lock_and_closes_the_directory()
    {
        var world = new FakeLockWorld();
        var h = new CoordinatorHarness("a", Providers, world);
        await h.StartAsync();

        await h.StopAsync();

        foreach (var p in Providers)
        {
            world.Journal.IndexOf($"a:stop:{p}").Should().BeGreaterThanOrEqualTo(0)
                .And.BeLessThan(world.Journal.IndexOf($"a:release:{p}"));
        }

        h.Coordinator.Owned.Should().BeEmpty();
        h.Directory.Disposed.Should().BeTrue();
        await h.DisposeAsync();
    }

    [Fact]
    public async Task A_hanging_graceful_stop_is_cut_off_by_the_handover_timeout_and_the_lock_is_still_released()
    {
        var world = new FakeLockWorld();
        var h = new CoordinatorHarness("a", ["p1"], world);
        h.Handler.OnStop = (_, ct) => Task.Delay(Timeout.InfiniteTimeSpan, ct);
        await h.StartAsync();

        var stopping = h.StopAsync();
        await WaitUntilAsync(() => world.Journal.Lines.Contains("a:stop:p1"));
        world.Journal.Lines.Should().NotContain("a:release:p1", "the lock is held while the stop is still running");
        h.Time.Advance(h.Options.HandoverTimeout);
        await stopping;

        world.Journal.Lines.Should().Contain("a:release:p1");
        world.HolderOf("p1").Should().BeNull();
    }

    [Fact]
    public async Task A_failing_graceful_stop_does_not_prevent_the_release()
    {
        var world = new FakeLockWorld();
        var h = new CoordinatorHarness("a", Providers, world);
        h.Handler.OnStop = (_, _) => throw new InvalidOperationException("flush failed");
        await h.StartAsync();

        await h.StopAsync();

        world.Journal.Lines.Count(l => l.Contains(":release:")).Should().Be(Providers.Length);
    }

    [Fact]
    public async Task When_the_database_is_unreachable_owned_providers_keep_running_and_recovery_is_seamless()
    {
        var world = new FakeLockWorld();
        await using var h = new CoordinatorHarness("a", Providers, world);
        await h.StartAsync();
        var before = world.Journal.Lines.Count;

        h.Directory.Failure = new InvalidOperationException("db down");
        await h.StepAsync(5);

        h.Coordinator.Owned.Should().BeEquivalentTo(Providers);
        world.Journal.Lines.Count.Should().Be(before, "nothing is stopped or restarted while the database is away");

        h.Directory.Failure = null;
        await h.StepAsync(2);
        h.Coordinator.Owned.Should().BeEquivalentTo(Providers);
        world.Journal.Lines.Count.Should().Be(before);
    }

    [Fact]
    public async Task A_lost_lock_that_is_still_free_is_taken_again_without_interrupting_the_reader()
    {
        var world = new FakeLockWorld();
        await using var h = new CoordinatorHarness("a", Providers, world);
        await h.StartAsync();

        h.Locks.Held["p1"].Break();
        await h.StepAsync();

        h.Coordinator.Owned.Should().Contain("p1");
        world.HolderOf("p1").Should().Be("a");
        h.Locks.Held["p1"].Lost.IsCancellationRequested.Should().BeFalse();
        world.Journal.Lines.Should().NotContain("a:stop:p1");
    }

    [Fact]
    public async Task A_confirmed_lock_takeover_stops_the_reader_even_if_the_membership_query_fails()
    {
        var world = new FakeLockWorld();
        await using var h = new CoordinatorHarness("a", Providers, world);
        await h.StartAsync();
        h.Directory.Failure = new InvalidOperationException("db down");
        h.Locks.Held["p1"].Break();
        world.StealFrom("p1", "b");
        await h.StepAsync(2);
        h.Coordinator.Owned.Should().NotContain("p1", "the lock service already confirmed the takeover");

        h.Directory.Failure = null;
        await h.StepAsync();

        h.Coordinator.Owned.Should().BeEquivalentTo("p2", "p3", "p4");
        world.HolderOf("p1").Should().Be("b", "the new owner keeps its lock");
        world.Journal.IndexOf("a:stop:p1").Should().BeGreaterThanOrEqualTo(0);
    }

    [Fact]
    public async Task Cannot_be_run_twice()
    {
        var world = new FakeLockWorld();
        await using var h = new CoordinatorHarness("a", Providers, world);
        await h.StartAsync();

        var second = () => h.Coordinator.RunAsync(Providers, h.Handler, CancellationToken.None);

        await second.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task Two_instances_split_the_providers_and_hand_over_in_order()
    {
        var world = new FakeLockWorld();
        string[] providers = ["p1", "p2", "p3", "p4", "p5"];
        await using var a = new CoordinatorHarness("a", providers, world, stabilization: TimeSpan.Zero);
        await using var b = new CoordinatorHarness("b", providers, world, stabilization: TimeSpan.Zero);
        await a.StartAsync();
        a.Coordinator.Owned.Should().HaveCount(5);
        a.Directory.Count = 2;
        b.Directory.Count = 2;

        await b.StartAsync();
        await a.StepAsync();
        await b.StepAsync();

        a.Coordinator.Owned.Should().HaveCount(3);
        b.Coordinator.Owned.Should().HaveCount(2);
        a.Coordinator.Owned.Intersect(b.Coordinator.Owned).Should().BeEmpty();
        a.Coordinator.Owned.Concat(b.Coordinator.Owned).Should().BeEquivalentTo(providers);
        var journal = world.Journal;
        foreach (var p in b.Coordinator.Owned)
        {
            journal.IndexOf($"a:stop:{p}").Should().BeLessThan(journal.IndexOf($"a:release:{p}"));
            journal.IndexOf($"a:release:{p}").Should().BeLessThan(journal.IndexOf($"b:acquire:{p}"));
            journal.IndexOf($"b:acquire:{p}").Should().BeLessThan(journal.IndexOf($"b:start:{p}"));
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = Stopwatch.StartNew();
        while (!condition())
        {
            deadline.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(10));
            await Task.Yield();
        }
    }
}
