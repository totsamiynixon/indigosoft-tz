using Aggregator.Coordination.Postgres;
using AwesomeAssertions;

namespace Aggregator.UnitTests.Coordination;

public sealed class FairShareTests
{
    [Theory]
    [InlineData(0, 1, 0)]
    [InlineData(0, 3, 0)]
    [InlineData(1, 3, 1)]
    [InlineData(3, 3, 1)]
    [InlineData(4, 3, 2)]
    [InlineData(10, 1, 10)]
    [InlineData(10, 3, 4)]
    [InlineData(10, 4, 3)]
    [InlineData(10, 5, 2)]
    public void Target_is_ceiling_of_providers_per_instance(int providers, int instances, int expected) =>
        FairShare.TargetCount(providers, instances).Should().Be(expected);

    [Fact]
    public void Shares_of_all_instances_always_cover_every_provider()
    {
        for (var instances = 1; instances <= 5; instances++)
        {
            for (var providers = 0; providers <= 10; providers++)
            {
                (FairShare.TargetCount(providers, instances) * instances).Should().BeGreaterThanOrEqualTo(providers);
            }
        }
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(-1, 1)]
    public void Target_rejects_a_missing_instance_and_negative_providers(int providers, int instances)
    {
        var act = () => FairShare.TargetCount(providers, instances);

        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void Preference_is_deterministic_and_independent_of_input_order()
    {
        string[] providers = ["a", "b", "c", "d", "e", "f"];

        var first = FairShare.ByPreference("node-1", providers);
        var second = FairShare.ByPreference("node-1", providers.Reverse());

        first.Should().Equal(second);
        first.Should().BeEquivalentTo(providers);
    }

    [Fact]
    public void Different_instances_prefer_different_providers()
    {
        var providers = Enumerable.Range(0, 20).Select(i => "p" + i).ToArray();

        var first = FairShare.ByPreference("node-1", providers).Take(10);
        var second = FairShare.ByPreference("node-2", providers).Take(10);

        first.Should().NotEqual(second);
    }

    [Fact]
    public void Surplus_is_the_least_preferred_tail()
    {
        string[] owned = ["a", "b", "c", "d", "e"];

        var surplus = FairShare.Surplus("node-1", owned, target: 3);

        surplus.Should().Equal(FairShare.ByPreference("node-1", owned).Skip(3));
        surplus.Should().HaveCount(2);
    }

    [Fact]
    public void Nothing_is_surplus_at_or_below_target()
    {
        FairShare.Surplus("node-1", ["a", "b"], target: 2).Should().BeEmpty();
        FairShare.Surplus("node-1", ["a", "b"], target: 5).Should().BeEmpty();
    }

    [Fact]
    public void Instance_id_and_provider_id_are_not_interchangeable_in_the_rank() =>
        FairShare.Rank("ab", "c").Should().NotBe(FairShare.Rank("a", "bc"));
}
