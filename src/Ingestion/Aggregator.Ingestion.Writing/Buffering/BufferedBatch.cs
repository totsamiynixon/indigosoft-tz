using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Ingestion.Writing.Buffering;

/// <summary>A batch read back from the disk buffer. Hand it to <see cref="DiskBuffer.Commit"/> once it is committed to the database.</summary>
internal sealed class BufferedBatch(BufferEntry entry, TickBatch command)
{
    public TickBatch Command { get; } = command;

    internal BufferEntry Entry { get; } = entry;
}
