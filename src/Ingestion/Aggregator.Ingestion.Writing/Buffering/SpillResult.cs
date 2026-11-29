namespace Aggregator.Ingestion.Writing.Buffering;

internal enum SpillResult
{
    Spilled,

    /// <summary>The size cap is reached: wait for the drain to free space.</summary>
    Full,

    /// <summary>The disk could not be written (full disk, directory gone): try again later.</summary>
    Failed,
}
