namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

internal sealed record Failure(Exception Error) : Inbound;
