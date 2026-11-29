using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Modules.Ticks.Postgres.Storage;

public sealed record TickWriteResult(BatchOutcome Outcome, List<RejectedRecord> Rejections)
{
    public IReadOnlyList<TickRecord>? InsertedTrades { get; init; }
}
