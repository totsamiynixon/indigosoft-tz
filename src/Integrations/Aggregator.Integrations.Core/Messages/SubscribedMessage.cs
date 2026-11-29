namespace Aggregator.Integrations.Core.Messages;

public sealed record SubscribedMessage(long? Epoch) : ProviderMessage;
