namespace Aggregator.Integrations.Core.History;

internal sealed class HistoryBanException() : Exception("The server imposed a ban without a recognized expiry.");
