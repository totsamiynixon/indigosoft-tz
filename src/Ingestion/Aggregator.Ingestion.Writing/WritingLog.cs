using Aggregator.Ingestion.Writing.Persistence;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Writing;

internal static partial class WritingLog
{
    /// <summary>How often a repeating failure is logged. The messages that say "Logged at most every 10 s" rely on it; the counters still count every occurrence.</summary>
    public static readonly TimeSpan ThrottleInterval = TimeSpan.FromSeconds(10);

    // ---------------------------------------------------------------- retry and poison records

    [LoggerMessage(EventId = 210, Message = "Batch write failed ({Kind} error); retry {Attempt} in {Delay}")]
    public static partial void WriteRetry(this ILogger logger, LogLevel level, Exception exception, WriteErrorKind kind, int attempt, TimeSpan delay);

    [LoggerMessage(EventId = 211, Level = LogLevel.Warning, Message = "The database kept failing for {GiveUpAfter}; the batch is handed over to the disk buffer")]
    public static partial void GivingUp(this ILogger logger, Exception exception, TimeSpan giveUpAfter);

    [LoggerMessage(EventId = 212, Level = LogLevel.Warning, Message = "A batch of {Items} items was refused because of its data (error {ErrorCode}); bisecting it to isolate the poison records")]
    public static partial void Bisecting(this ILogger logger, string errorCode, int items);

    [LoggerMessage(EventId = 213, Level = LogLevel.Error, Message = "A poison record of provider {ProviderId} (error {ErrorCode}) was moved to quarantine. Logged at most every 10 s per provider; tick.write.poison counts every one")]
    public static partial void PoisonRecord(this ILogger logger, string providerId, string errorCode);

    [LoggerMessage(EventId = 214, Level = LogLevel.Critical, Message = "A poison record of provider {ProviderId} (error {ErrorCode}) could not even be quarantined and is dropped")]
    public static partial void PoisonNotQuarantined(this ILogger logger, Exception exception, string providerId, string errorCode);

    // ---------------------------------------------------------------- disk buffer

    [LoggerMessage(EventId = 220, Level = LogLevel.Information, Message = "Disk buffer {Directory} is ready: {Entries} batches ({Bytes} bytes) from a previous run wait to be replayed")]
    public static partial void DiskBufferReady(this ILogger logger, string directory, int entries, long bytes);

    [LoggerMessage(EventId = 221, Level = LogLevel.Warning, Message = "Disk buffer {Path}: a torn or corrupted tail of {Bytes} bytes was truncated at offset {Offset}")]
    public static partial void DiskBufferTornTail(this ILogger logger, string path, long bytes, long offset);

    [LoggerMessage(EventId = 222, Level = LogLevel.Critical, Message = "Disk buffer {Path}: the entry at offset {Offset} is damaged or its file is gone and cannot be replayed; it is skipped")]
    public static partial void DiskBufferEntryUnreadable(this ILogger logger, Exception exception, string path, long offset);

    [LoggerMessage(EventId = 223, Level = LogLevel.Warning, Message = "Disk buffer {Path}: the segment file could not be deleted; the next start deals with it (a replayed segment is replayed again, an empty one is removed)")]
    public static partial void DiskBufferSegmentNotDeleted(this ILogger logger, Exception exception, string path);

    [LoggerMessage(EventId = 224, Level = LogLevel.Error, Message = "Disk buffer is full ({Bytes} bytes); batches wait for the replay to free space, so the readers are throttled. Logged at most every 10 s")]
    public static partial void DiskBufferFull(this ILogger logger, long bytes);

    [LoggerMessage(EventId = 225, Level = LogLevel.Error, Message = "Appending to the disk buffer failed; retrying. Logged at most every 10 s")]
    public static partial void DiskBufferAppendFailed(this ILogger logger, Exception exception);

    [LoggerMessage(EventId = 226, Level = LogLevel.Error, Message = "Reading from the disk buffer failed; retrying. Logged at most every 10 s")]
    public static partial void DiskBufferReadFailed(this ILogger logger, Exception exception);

    [LoggerMessage(EventId = 227, Level = LogLevel.Information, Message = "The disk buffer is drained; batches go straight to the database again")]
    public static partial void DiskBufferDrained(this ILogger logger);

    // ---------------------------------------------------------------- writer lifecycle

    [LoggerMessage(EventId = 230, Level = LogLevel.Critical, Message = "The disk buffer replay failed unexpectedly; the writer stops with it")]
    public static partial void ReplayFailed(this ILogger logger, Exception exception);

    [LoggerMessage(EventId = 231, Level = LogLevel.Information, Message = "The writer stopped before the disk buffer was drained; the remaining batches stay on disk and are replayed at the next start")]
    public static partial void BufferNotDrained(this ILogger logger);

    [LoggerMessage(EventId = 232, Level = LogLevel.Warning, Message = "The write path was stopped with unwritten items: {Items} were persisted to the disk buffer and are replayed at the next start")]
    public static partial void UnwrittenSpilled(this ILogger logger, int items);

    [LoggerMessage(EventId = 233, Level = LogLevel.Critical, Message = "The write path was stopped and the disk buffer could not take everything: {Lost} items are lost ({Spilled} were persisted); providers with a sequence backfill them from the stored checkpoint")]
    public static partial void UnwrittenLost(this ILogger logger, int lost, int spilled);

    [LoggerMessage(EventId = 234, Level = LogLevel.Critical, Message = "The write loop failed unexpectedly; what is in hand and queued is persisted to the disk buffer and the writer stops")]
    public static partial void WriteLoopFailed(this ILogger logger, Exception exception);

    // ---------------------------------------------------------------- stats

    [LoggerMessage(EventId = 240, Level = LogLevel.Information, Message = "in {Received}/s, written {Written}/s, queue {QueuePercent}%")]
    public static partial void Stats(this ILogger logger, long received, long written, int queuePercent);
}
