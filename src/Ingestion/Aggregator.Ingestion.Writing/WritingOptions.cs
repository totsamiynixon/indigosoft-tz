namespace Aggregator.Ingestion.Writing;

/// <summary>Settings of the batch-writing side (configuration section "Ingestion:Writing").</summary>
public sealed class WritingOptions
{
    public const string SectionName = "Ingestion:Writing";

    /// <summary>Capacity of the bounded queue between the readers and the writer. Full = producers wait (backpressure).</summary>
    public int QueueCapacity { get; set; } = 10_000;

    public int MaxBatchSize { get; set; } = 500;
    public TimeSpan MaxBatchDelay { get; set; } = TimeSpan.FromMilliseconds(200);

    /// <summary>Total time allowed for draining the queue on shutdown.</summary>
    public TimeSpan DrainTimeout { get; set; } = TimeSpan.FromSeconds(20);

    public TimeSpan WriteRetryBaseDelay { get; set; } = TimeSpan.FromMilliseconds(200);
    public TimeSpan WriteRetryMaxDelay { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan WriteAttemptTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Spill to the disk buffer when the database has been failing for this long.</summary>
    public TimeSpan DiskBufferAfter { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>
    /// Where the disk buffer keeps its segment files. A relative path is resolved against the working directory of the process.
    /// The directory is created at startup; the host refuses to start when it cannot be written or is already used by another instance.
    /// </summary>
    public string DiskBufferDirectory { get; set; } = "buffer-data/ticks";

    /// <summary>Common in-flight journal for staged writers targeting one database. Defaults to the mode's in-flight subdirectory.</summary>
    public string? StagedJournalDirectory { get; set; }

    public long DiskBufferMaxBytes { get; set; } = 1L * 1024 * 1024 * 1024;

    /// <summary>A new segment file is started once the current one has reached this size (a segment is deleted when all its batches are in the database).</summary>
    public long DiskBufferSegmentBytes { get; set; } = 16L * 1024 * 1024;
}
