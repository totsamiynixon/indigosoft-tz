namespace Aggregator.Integrations.Core;

/// <summary>What a provider can do; drives the reader's gap handling.</summary>
public sealed record ProviderCapabilities(
    bool HasSequence,
    bool HasBackfill,
    bool SnapshotOnSubscribe,
    bool AllowsOverlappingConnections = true,
    bool HasAnonymousTrades = false);
