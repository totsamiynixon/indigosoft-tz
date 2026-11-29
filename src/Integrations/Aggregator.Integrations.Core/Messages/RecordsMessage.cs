namespace Aggregator.Integrations.Core.Messages;

public sealed record RecordsMessage(IReadOnlyList<ParsedItem> Items) : ProviderMessage;
