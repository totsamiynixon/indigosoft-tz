using System.Text.Json;
using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.Messages;

namespace Aggregator.IntegrationTests.Exchanges;

internal sealed class ArchiveProtocol(ProviderOptions provider) : PublicTradeProtocol(provider)
{
    public override ProviderCapabilities Capabilities { get; } = new(false, false, false, AllowsOverlappingConnections: false);
    public override IReadOnlyList<string> CreateSubscribeMessages() => ["{}"];
    protected override ProviderMessage Decode(JsonElement row, DateTimeOffset receivedAt) =>
        Trade(ReadPair(row.GetProperty("symbol")), row.GetProperty("number").GetInt64(), 12, 1,
            row.GetProperty("ms").GetInt64(), receivedAt, row);
}
