using System.Collections.Frozen;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Batching;

internal static class BatchCommands
{
    private static readonly IReadOnlyDictionary<string, SequenceCheckpoint> NoCheckpoints = FrozenDictionary<string, SequenceCheckpoint>.Empty;

    /// <summary>Records plus rejections: the units a failing batch is bisected over.</summary>
    public static int ItemCount(this TickBatch command) => command.Records.Count + command.Rejected.Count;

    public static TickBatch WithoutCheckpoints(this TickBatch command) =>
        new(command.Records, command.Rejected, NoCheckpoints) { ValidatedAtUtc = command.ValidatedAtUtc };

    public static TickBatch CheckpointsOnly(this TickBatch command) =>
        new([], [], command.Checkpoints);

    public static TickBatch RejectionOnly(RejectedRecord rejection) =>
        new([], [rejection], NoCheckpoints);

    /// <summary>Splits the items (records first, then rejections) into two halves, without checkpoints.</summary>
    public static (TickBatch First, TickBatch Second) Halve(this TickBatch command)
    {
        var count = command.ItemCount();
        var middle = count / 2;
        return (command.Slice(0, middle), command.Slice(middle, count));
    }

    /// <summary>The items in [from, to) of the concatenation Records ++ Rejected.</summary>
    private static TickBatch Slice(this TickBatch command, int from, int to)
    {
        var recordCount = command.Records.Count;
        var records = command.Records.Skip(from).Take(Math.Max(0, Math.Min(to, recordCount) - from)).ToList();
        var rejected = command.Rejected.Skip(Math.Max(0, from - recordCount)).Take(Math.Max(0, to - Math.Max(from, recordCount))).ToList();
        return new TickBatch(records, rejected, NoCheckpoints) { ValidatedAtUtc = command.ValidatedAtUtc };
    }
}
