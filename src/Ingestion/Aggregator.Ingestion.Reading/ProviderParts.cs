using Aggregator.Integrations.Core;

namespace Aggregator.Ingestion.Reading;

/// <summary>
/// What an integration builds for one configured provider: its protocol and, when the protocol needs one, its backfill client.
/// Building them is also how an integration checks its own configuration rules, so the options validator and the reader factory both go through here.
/// </summary>
internal readonly record struct ProviderParts(IProviderProtocol Protocol, IBackfillClient? Backfill)
{
    /// <exception cref="ArgumentException">The integration rejected the configuration of the provider.</exception>
    /// <exception cref="InvalidOperationException">The integration rejected the configuration of the provider.</exception>
    public static ProviderParts Build(IProviderIntegration integration, ProviderOptions options)
    {
        var protocol = integration.CreateProtocol(options);
        var backfill = protocol.Capabilities.HasBackfill
            ? integration.CreateBackfillClient(options)
                ?? throw new InvalidOperationException($"Provider '{options.Id}' ({options.Type}) supports backfill but its integration created no client.")
            : null;
        return new ProviderParts(protocol, backfill);
    }
}
