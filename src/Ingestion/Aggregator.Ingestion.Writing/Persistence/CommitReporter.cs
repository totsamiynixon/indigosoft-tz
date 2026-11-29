using Aggregator.Core;
using Aggregator.Ingestion.Writing.Batching;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Persistence;

/// <summary>Records the outcome after the database transaction commits.</summary>
internal static class CommitReporter
{
    private static readonly KeyValuePair<string, object?> DatabaseLayer = new("layer", "database");

    public static void Report(TickBatch command, BatchOutcome outcome, int? inputCount = null)
    {
        if (LabTrace.Enabled) LabTrace.Write("db.committed", new { batch = command.CommandId, command.Records, command.Rejected, outcome });
        AggregatorTelemetry.Written.Add(outcome.Inserted);
        AggregatorTelemetry.Duplicates.Add(outcome.Duplicates, DatabaseLayer);
        AggregatorTelemetry.Conflicts.Add(outcome.Conflicts);
        AggregatorTelemetry.Quarantined.Add(outcome.Quarantined);
        AggregatorTelemetry.BatchSize.Record(inputCount ?? command.ItemCount());
    }
}
