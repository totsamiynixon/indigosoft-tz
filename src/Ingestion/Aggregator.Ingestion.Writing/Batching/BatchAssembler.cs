using Aggregator.Core;
using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Writing.Persistence;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Batching;

/// <summary>Turns collected queue items into the idempotent store command.</summary>
internal static class BatchAssembler
{
    private static readonly KeyValuePair<string, object?> BatchLayer = new("layer", "batch");

    /// <summary>
    /// Removes duplicate keys inside the batch (first wins: the same content is a duplicate, different content a conflict that goes
    /// to quarantine) and computes the highest (epoch, seq) per provider, the checkpoint that travels with the batch.
    /// </summary>
    public static TickBatch Assemble(IReadOnlyList<IngestItem> items)
    {
        var records = new List<TickRecord>(items.Count);
        var rejected = new List<RejectedRecord>();
        var firstHashes = new Dictionary<TickKey, long>(items.Count);
        var checkpoints = new Dictionary<string, SequenceCheckpoint>();

        foreach (var item in items)
        {
            if (item.Seq is { } seq && item.Record?.TradeSequence is null && item.Rejection?.TradeSequence is null)
            {
                // A sequence without an epoch counts as epoch 0, like in the readers' tracker.
                Advance(checkpoints, item.ProviderId, new SequenceCheckpoint(item.Epoch ?? 0, seq));
            }

            if (item.Rejection is { } rejection)
            {
                rejected.Add(rejection);
            }

            if (item.Record is { } record)
            {
                Collect(record, records, rejected, firstHashes);
            }
        }

        return new TickBatch(records, rejected, checkpoints);
    }

    private static void Collect(TickRecord record, List<TickRecord> records, List<RejectedRecord> rejected, Dictionary<TickKey, long> firstHashes)
    {
        var hash = TradeValues.ContentHash(record.Ticker, record.Price, record.Volume, record.TimestampUtc, record.TradeSequence);
        if (firstHashes.TryAdd(record.Key, hash))
        {
            records.Add(record);
        }
        else if (firstHashes[record.Key] == hash)
        {
            AggregatorTelemetry.Duplicates.Add(1, BatchLayer);
        }
        else
        {
            AggregatorTelemetry.Conflicts.Add(1);
            rejected.Add(new RejectedRecord(
                record.ProviderId,
                QuarantinePayload.Of(record),
                RejectReasonCodes.Conflict,
                $"Trade {record.TradeId} appeared twice in one batch with different content; the first version is kept.",
                record.ReceivedAtUtc) { TradeSequence = record.TradeSequence });
        }
    }

    /// <summary>A newer epoch replaces the position, within one epoch it only grows (the same rule the database applies).</summary>
    private static void Advance(Dictionary<string, SequenceCheckpoint> checkpoints, string providerId, SequenceCheckpoint candidate)
    {
        if (!checkpoints.TryGetValue(providerId, out var current)
            || candidate.Epoch > current.Epoch
            || (candidate.Epoch == current.Epoch && candidate.Seq > current.Seq))
        {
            checkpoints[providerId] = candidate;
        }
    }
}
