namespace Aggregator.Ingestion.Writing.Buffering;

internal readonly record struct BufferEntry(BufferSegment Segment, long Offset, int Length);
