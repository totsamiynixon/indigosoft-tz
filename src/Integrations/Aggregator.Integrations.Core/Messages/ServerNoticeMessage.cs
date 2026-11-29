namespace Aggregator.Integrations.Core.Messages;

/// <summary>Provider-side notice, e.g. maintenance. Fatal = do not retry quickly (e.g. invalid key).</summary>
public sealed record ServerNoticeMessage(string Code, string Text, bool Fatal) : ProviderMessage;
