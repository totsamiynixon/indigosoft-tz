namespace Aggregator.Modules.Ticks.Contracts.Recovery;

public sealed record StartTradeCollectionCommand(string Source, string Instrument, long FirstSequence);
