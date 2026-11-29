namespace Aggregator.Integrations.Core.Messages;

public sealed record MalformedMessage(string Reason, string ReasonCode, string RawPayload) : ProviderMessage;
