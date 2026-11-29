namespace Aggregator.Integrations.Core.Messages;

/// <summary>The provider expects <see cref="ReplyText"/> back (null = no reply needed).</summary>
public sealed record PingMessage(string? ReplyText) : ProviderMessage;
