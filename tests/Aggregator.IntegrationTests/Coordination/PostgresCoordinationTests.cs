using Aggregator.IntegrationTests.Infrastructure;
using AwesomeAssertions;
using Npgsql;
using Xunit;

namespace Aggregator.IntegrationTests.Coordination;

/// <summary>
/// Several real coordinators against one Postgres. Every test uses its own application_name prefix and provider ids, so
/// tests neither see each other as instances nor compete for the same locks. A node "crashes" when its proxy is cut: the
/// server drops its backends (and with them its advisory locks) while the process itself learns nothing.
/// </summary>
[Collection(PostgresCollection.Name)]
public sealed class PostgresCoordinationTests(PostgresFixture postgres) : IAsyncLifetime
{
    private readonly string _testId = Guid.NewGuid().ToString("N")[..8];
    private readonly OwnershipMonitor _monitor = new();
    private readonly List<CoordinationNode> _nodes = [];

    private string Prefix => $"tick-test-{_testId}:";

    private string[] Providers(int count) => [.. Enumerable.Range(1, count).Select(i => $"{_testId}-provider-{i}")];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes)
        {
            await node.DisposeAsync();
        }
    }

    [Fact]
    public async Task A_single_instance_owns_every_provider()
    {
        var providers = Providers(6);
        var a = StartNode("a", providers);

        await Eventually.Holds(() => a.Owned.Count == 6, "a owns all 6");

        a.Owned.Should().BeEquivalentTo(providers);
        _monitor.ReadingNow("a").Should().BeEquivalentTo(providers);
        (await AdvisoryLocksHeldAsync()).Should().Be(6);
    }

    [Fact]
    public async Task A_second_instance_joining_takes_its_share_and_the_old_owner_stops_first()
    {
        var providers = Providers(6);
        var a = StartNode("a", providers);
        await Eventually.Holds(() => a.Owned.Count == 6, "a owns all 6");

        var b = StartNode("b", providers);

        await Eventually.Holds(() => a.Owned.Count == 3 && b.Owned.Count == 3, "a and b own 3 each");
        a.Owned.Intersect(b.Owned).Should().BeEmpty();
        a.Owned.Concat(b.Owned).Should().BeEquivalentTo(providers);
        foreach (var moved in b.Owned)
        {
            var events = _monitor.Events;
            events.ToList().IndexOf($"a:stop:{moved}").Should().BeGreaterThanOrEqualTo(0)
                .And.BeLessThan(events.ToList().IndexOf($"b:start:{moved}"));
        }

        _monitor.Violations.Should().BeEmpty("a provider is never read by two instances at once");
    }

    [Fact]
    public async Task A_graceful_stop_hands_everything_over_and_the_other_instance_takes_it()
    {
        var providers = Providers(4);
        var a = StartNode("a", providers);
        var b = StartNode("b", providers);
        await Eventually.Holds(() => a.Owned.Count == 2 && b.Owned.Count == 2, "2 each");

        await a.StopAsync();

        a.Owned.Should().BeEmpty();
        _monitor.ReadingNow("a").Should().BeEmpty();
        await Eventually.Holds(() => b.Owned.Count == 4, "b takes over the 2 handed-over providers");
        _monitor.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task A_crashed_instance_is_replaced_within_a_bounded_time_and_the_returning_one_gets_its_share_back()
    {
        var providers = Providers(6);
        var a = StartNode("a", providers);
        var b = StartNode("b", providers);
        await Eventually.Holds(() => a.Owned.Count == 3 && b.Owned.Count == 3, "3 each");

        _monitor.NodeDied("a");
        await a.Proxy.CutAsync();

        await Eventually.Holds(() => b.Owned.Count == 6, "b takes over everything a owned", TimeSpan.FromSeconds(20));
        _monitor.Violations.Should().BeEmpty();

        await a.StopAsync(); // the crashed process is gone for good
        var returned = StartNode("a2", providers);

        await Eventually.Holds(() => b.Owned.Count == 3 && returned.Owned.Count == 3, "rebalanced back to 3 each");
        b.Owned.Intersect(returned.Owned).Should().BeEmpty();
        _monitor.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task A_partitioned_instance_gives_back_what_the_others_grabbed_when_it_reconnects()
    {
        var providers = Providers(6);
        var a = StartNode("a", providers);
        var b = StartNode("b", providers);
        await Eventually.Holds(() => a.Owned.Count == 3 && b.Owned.Count == 3, "3 each");
        var aHad = a.Owned.ToArray();

        await a.Proxy.CutAsync();
        await Eventually.Holds(() => b.Owned.Count == 6, "b grabs the locks that vanished with a connections", TimeSpan.FromSeconds(20));
        a.Owned.Should().BeEquivalentTo(aHad, "a cannot know while the database is unreachable");

        a.Proxy.Restore();

        await Eventually.Holds(() => a.Owned.Count == 3 && b.Owned.Count == 3, "back to 3 each after a reconnects");
        a.Owned.Intersect(b.Owned).Should().BeEmpty();
        a.Owned.Concat(b.Owned).Should().BeEquivalentTo(providers);
        _monitor.ReadingNow("a").Should().BeEquivalentTo(a.Owned);
        _monitor.ReadingNow("b").Should().BeEquivalentTo(b.Owned);
    }

    [Fact]
    public async Task A_brief_database_outage_keeps_the_providers_running_and_the_locks_come_back()
    {
        var providers = Providers(4);
        var a = StartNode("a", providers);
        await Eventually.Holds(() => a.Owned.Count == 4, "a owns all 4");

        await a.Proxy.CutAsync();
        await Eventually.HoldsAsync(async () => await AdvisoryLocksHeldAsync() == 0, "the database has released every disconnected session lock");

        a.Owned.Should().BeEquivalentTo(providers);
        _monitor.ReadingNow("a").Should().BeEquivalentTo(providers, "reading never stopped");

        a.Proxy.Restore();

        await Eventually.HoldsAsync(async () => await AdvisoryLocksHeldAsync() == 4, "the 4 locks are held again after recovery");
        a.Owned.Should().BeEquivalentTo(providers);
        _monitor.Events.Count(e => e.Contains(":stop:")).Should().Be(0, "nothing was handed over");
        _monitor.Events.Count(e => e.Contains(":start:")).Should().Be(4, "nothing was restarted");
    }

    private CoordinationNode StartNode(string id, string[] providers)
    {
        var node = CoordinationNode.Create(id, Prefix, providers, _monitor, postgres.ConnectionString);
        _nodes.Add(node);
        node.Start();
        return node;
    }

    private async Task<long> AdvisoryLocksHeldAsync()
    {
        await using var connection = new NpgsqlConnection(postgres.ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            """
            SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
            WHERE l.locktype = 'advisory' AND l.granted AND starts_with(a.application_name, @prefix)
            """,
            connection);
        command.Parameters.AddWithValue("prefix", Prefix);
        return (long)(await command.ExecuteScalarAsync())!;
    }
}
