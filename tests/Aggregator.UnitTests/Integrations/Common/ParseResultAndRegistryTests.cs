using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts;
using AwesomeAssertions;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;

namespace Aggregator.UnitTests.Integrations.Common;

public class ParseResultAndRegistryTests
{
    [Fact]
    public void Failure_builds_a_rejected_record_from_the_raw_payload()
    {
        var failure = new ParseFailure(RejectReasonCodes.SchemaViolation, "Invalid price");
        var at = new DateTimeOffset(2026, 11, 27, 7, 0, 0, TimeSpan.Zero);

        var rejection = failure.ToRejection("alpha-1", "{\"price\":\"abc\"}", at);

        rejection.Should().Be(new RejectedRecord("alpha-1", "{\"price\":\"abc\"}", RejectReasonCodes.SchemaViolation, failure.Reason, at));
    }

    [Fact]
    public void Value_of_a_failure_and_failure_of_a_success_throw()
    {
        FluentActions.Invoking(() => ParseResult<int>.Fail("x", "y").Value).Should().Throw<InvalidOperationException>();
        FluentActions.Invoking(() => ParseResult<int>.Ok(1).Failure).Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void TryGetValue_reports_both_outcomes()
    {
        ParseResult<int>.Ok(5).TryGetValue(out var value, out _).Should().BeTrue();
        value.Should().Be(5);

        ParseResult<int>.Fail("c", "r").TryGetValue(out _, out var failure).Should().BeFalse();
        failure.Should().Be(new ParseFailure("c", "r"));
    }

    [Fact]
    public void Registry_resolves_case_insensitively()
    {
        var alpha = Integration("alpha");
        var sut = new ProviderIntegrationRegistry([alpha, Integration("beta")]);

        sut.Get("ALPHA").Should().BeSameAs(alpha);
        sut.Get("alpha").Should().BeSameAs(alpha);
    }

    [Fact]
    public void Registry_names_the_unknown_and_known_types()
    {
        var sut = new ProviderIntegrationRegistry([Integration("alpha"), Integration("beta")]);

        FluentActions.Invoking(() => sut.Get("delta")).Should().Throw<KeyNotFoundException>()
            .WithMessage("*'delta'*alpha, beta*");
    }

    [Fact]
    public void Registry_rejects_duplicate_types() =>
        FluentActions.Invoking(() => new ProviderIntegrationRegistry([Integration("alpha"), Integration("ALPHA")]))
            .Should().Throw<ArgumentException>();

    [Fact]
    public void Registry_is_built_from_registered_integrations_once()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Integration("alpha"));
        services.AddProviderIntegrationRegistry().AddProviderIntegrationRegistry();
        using var provider = services.BuildServiceProvider();

        var registry = provider.GetRequiredService<ProviderIntegrationRegistry>();

        registry.Get("alpha").Type.Should().Be("alpha");
        services.Count(d => d.ServiceType == typeof(ProviderIntegrationRegistry)).Should().Be(1);
    }

    private static IProviderIntegration Integration(string type)
    {
        var integration = Substitute.For<IProviderIntegration>();
        integration.Type.Returns(type);
        return integration;
    }
}
