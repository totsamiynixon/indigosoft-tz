using Aggregator.Ingestion.Reading;
using Aggregator.Integrations.Core;
using Aggregator.UnitTests.Ingestion.Reading.Fakes;
using AwesomeAssertions;
using NSubstitute;

namespace Aggregator.UnitTests.Ingestion.Reading;

public sealed class ProvidersOptionsTests
{
    private static readonly string[] KnownTypes = ["alpha", "deribit", "gamma"];

    private static ProviderOptions Provider(string id = "alpha-1", string type = "alpha", Action<ProviderOptions>? configure = null)
    {
        var options = new ProviderOptions { Id = id, Type = type, Instruments = ["BTC-PERPETUAL"], WebSocketUrl = new Uri("ws://localhost:9001/ws") };
        configure?.Invoke(options);
        return options;
    }

    private static Action Validate(params ProviderOptions[] providers) =>
        () =>
        {
            var integrations = KnownTypes.Select(type =>
            {
                var integration = Substitute.For<IProviderIntegration>();
                integration.Type.Returns(type);
                integration.CreateProtocol(Arg.Any<ProviderOptions>()).Returns(new TestProtocol(type));
                return integration;
            });
            var result = new ProvidersOptionsValidator(integrations).Validate(null, new ProvidersOptions().With(providers));
            if (result.Failed) throw new InvalidOperationException(result.FailureMessage);
        };

    [Fact]
    public void A_correct_configuration_is_accepted_including_wss_and_a_type_in_any_case()
    {
        Validate(Provider("a", "ALPHA"), Provider("b", "deribit", p => p.WebSocketUrl = new Uri("wss://host/ws"))).Should().NotThrow();
    }

    [Fact]
    public void An_empty_list_is_valid()
    {
        Validate().Should().NotThrow();
    }

    [Fact]
    public void Duplicate_ids_are_rejected_and_named()
    {
        Validate(Provider("alpha-1"), Provider("alpha-1")).Should().Throw<InvalidOperationException>().WithMessage("*'alpha-1'*2 times*");
    }

    [Fact]
    public void An_unknown_integration_type_is_rejected_with_the_known_ones_listed()
    {
        Validate(Provider(type: "delta")).Should().Throw<InvalidOperationException>().WithMessage("*unknown integration type 'delta'*alpha, deribit, gamma*");
    }

    [Fact]
    public void A_missing_url_is_rejected()
    {
        Validate(Provider(configure: p => p.WebSocketUrl = null!)).Should().Throw<InvalidOperationException>().WithMessage("*WebSocketUrl*");
    }

    [Theory]
    [InlineData("http://localhost/ws")]
    [InlineData("/relative")]
    public void A_url_that_is_not_an_absolute_websocket_url_is_rejected(string url)
    {
        Validate(Provider(configure: p => p.WebSocketUrl = new Uri(url, UriKind.RelativeOrAbsolute)))
            .Should().Throw<InvalidOperationException>().WithMessage("*WebSocketUrl*");
    }

    [Fact]
    public void A_websocket_only_integration_rejects_a_configured_history_endpoint()
    {
        Validate(Provider(configure: p => p.RestUrl = new Uri("https://localhost/history")))
            .Should().Throw<InvalidOperationException>().WithMessage("*RestUrl*history adapter*");
    }

    [Fact]
    public void An_empty_id_is_rejected()
    {
        Validate(Provider(id: " ")).Should().Throw<InvalidOperationException>().WithMessage("*Id is empty*");
    }

    [Theory]
    [InlineData("ConnectTimeout")]
    [InlineData("IdleTimeout")]
    [InlineData("MaxConnectionLifetime")]
    public void Non_positive_timeouts_are_rejected(string property)
    {
        Validate(Provider(configure: p =>
        {
            switch (property)
            {
                case "ConnectTimeout": p.ConnectTimeout = TimeSpan.Zero; break;
                case "IdleTimeout": p.IdleTimeout = TimeSpan.FromSeconds(-1); break;
                default: p.MaxConnectionLifetime = TimeSpan.Zero; break;
            }
        })).Should().Throw<InvalidOperationException>().WithMessage($"*{property}*positive*");
    }

    [Fact]
    public void A_non_positive_message_limit_is_rejected()
    {
        Validate(Provider(configure: p => p.MaxMessageBytes = 0)).Should().Throw<InvalidOperationException>().WithMessage("*MaxMessageBytes*");
    }

    [Fact]
    public void Every_problem_is_reported_in_one_message()
    {
        var act = Validate(
            Provider("a", "delta"),
            Provider("a", "alpha", p => p.IdleTimeout = TimeSpan.Zero));

        act.Should().Throw<InvalidOperationException>()
            .Which.Message.Should().Contain("2 times").And.Contain("unknown integration type").And.Contain("IdleTimeout");
    }
}
