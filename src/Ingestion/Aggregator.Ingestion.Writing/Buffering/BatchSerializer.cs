using System.Text.Json;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Buffering;

/// <summary>The JSON form of a store command as kept in the disk buffer. Strings are escaped, so any raw payload (NUL characters included) survives the round trip.</summary>
internal static class BatchSerializer
{
    public static byte[] Serialize(TickBatch command) =>
        JsonSerializer.SerializeToUtf8Bytes(new BatchEnvelope(
            [.. command.Records],
            [.. command.Rejected],
            new Dictionary<string, SequenceCheckpoint>(command.Checkpoints), command.CommandId, command.ValidatedAtUtc));

    public static TickBatch Deserialize(ReadOnlySpan<byte> payload)
    {
        var envelope = JsonSerializer.Deserialize<BatchEnvelope>(payload)
                       ?? throw new JsonException("Disk buffer entry is empty.");
        return new TickBatch(envelope.Records, envelope.Rejected, envelope.Checkpoints)
        {
            CommandId = envelope.CommandId ?? new Guid(System.Security.Cryptography.SHA256.HashData(payload).AsSpan(0, 16)),
            ValidatedAtUtc = envelope.ValidatedAtUtc,
        };
    }
}
