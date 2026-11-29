namespace Aggregator.Ingestion.Writing.Buffering;

internal sealed class BufferSegment(string path)
{
    public string Path { get; } = path;

    /// <summary>Open for appending while this is the active segment, null otherwise.</summary>
    public FileStream? Writer { get; set; }

    /// <summary>Bytes of complete entries.</summary>
    public long Length { get; set; }

    public int Entries { get; set; }

    public int Committed { get; set; }
}
