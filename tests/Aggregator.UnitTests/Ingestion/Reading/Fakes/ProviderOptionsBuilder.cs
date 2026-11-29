
namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

internal sealed class ProviderOptionsBuilder(string id)
{
    public Aggregator.Integrations.Core.ProviderOptions Options { get; } = ReadKit.Options(id);

    public TestProtocol Protocol { get; } = new(id);
}
