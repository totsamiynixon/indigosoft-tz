using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Reading;

internal static partial class ReaderLog
{
    [LoggerMessage(EventId = 100, Level = LogLevel.Information, Message = "Reading {Enabled} provider(s), {Disabled} disabled")]
    public static partial void ReadingProviders(this ILogger logger, int enabled, int disabled);

    [LoggerMessage(EventId = 101, Level = LogLevel.Warning, Message = "No provider is enabled: nothing will be read")]
    public static partial void NoEnabledProvider(this ILogger logger);

    [LoggerMessage(EventId = 102, Level = LogLevel.Information, Message = "Reader of {ProviderId} started")]
    public static partial void ReaderStarted(this ILogger logger, string providerId);

    [LoggerMessage(EventId = 103, Level = LogLevel.Information, Message = "Reader of {ProviderId} stopped")]
    public static partial void ReaderStopped(this ILogger logger, string providerId);

    [LoggerMessage(EventId = 104, Level = LogLevel.Error, Message = "Reader of {ProviderId} crashed and is no longer reading")]
    public static partial void ReaderCrashed(this ILogger logger, string providerId, Exception exception);

    [LoggerMessage(EventId = 105, Level = LogLevel.Error, Message = "{ProviderId}: the ingestion queue is closed, the reader stops")]
    public static partial void QueueClosed(this ILogger logger, string providerId);

    [LoggerMessage(EventId = 110, Level = LogLevel.Information, Message = "{ProviderId}: connected and subscribed")]
    public static partial void Connected(this ILogger logger, string providerId);

    [LoggerMessage(EventId = 111, Level = LogLevel.Information, Message = "{ProviderId}: the connection was closed, code {CloseCode} {Description}; reconnecting (logged at most every 10 s)")]
    public static partial void ServerClosed(this ILogger logger, string providerId, int? closeCode, string? description);

    [LoggerMessage(EventId = 112, Level = LogLevel.Warning, Message = "{ProviderId}: provider notice {Code}: {Text}")]
    public static partial void ServerNotice(this ILogger logger, string providerId, string code, string text);

    [LoggerMessage(EventId = 113, Level = LogLevel.Debug, Message = "{ProviderId}: closing the socket failed")]
    public static partial void CloseFailed(this ILogger logger, string providerId, Exception exception);

    [LoggerMessage(EventId = 114, Level = LogLevel.Warning, Message = "{ProviderId}: the connection failed ({Reason}); reconnecting with backoff (logged at most every 10 s)")]
    public static partial void SessionFailed(this ILogger logger, string providerId, string reason, Exception exception);

    [LoggerMessage(EventId = 115, Level = LogLevel.Error, Message = "{ProviderId}: needs attention ({Reason}): the provider refuses us (bad credentials or a fatal notice); retrying only at the maximum backoff")]
    public static partial void NeedsAttention(this ILogger logger, string providerId, string reason, Exception? exception);

    [LoggerMessage(EventId = 120, Level = LogLevel.Information, Message = "{ProviderId}: connection rotated (make-before-break)")]
    public static partial void Rotated(this ILogger logger, string providerId);

    [LoggerMessage(EventId = 121, Level = LogLevel.Warning, Message = "{ProviderId}: could not open the replacement connection, keeping the old one")]
    public static partial void RotationFailed(this ILogger logger, string providerId, Exception exception);

    [LoggerMessage(EventId = 122, Level = LogLevel.Warning, Message = "{ProviderId}: the replacement connection delivered no data (ended: {Ended}), keeping the old one")]
    public static partial void RotationAbandoned(this ILogger logger, string providerId, bool ended, Exception? exception);

    [LoggerMessage(EventId = 123, Level = LogLevel.Warning, Message = "{ProviderId}: a retired connection ended with an error")]
    public static partial void RetiredConnectionFailed(this ILogger logger, string providerId, Exception exception);

    [LoggerMessage(EventId = 130, Level = LogLevel.Information, Message = "{ProviderId}: resuming from checkpoint epoch {Epoch} seq {Seq}")]
    public static partial void Resuming(this ILogger logger, string providerId, long epoch, long seq);

    [LoggerMessage(EventId = 131, Level = LogLevel.Warning, Message = "{ProviderId}: reading the checkpoint failed, retrying with backoff")]
    public static partial void CheckpointLoadFailed(this ILogger logger, string providerId, Exception exception);

    [LoggerMessage(EventId = 132, Level = LogLevel.Information, Message = "{ProviderId}: provider epoch changed to {Epoch}, sequence tracking restarts")]
    public static partial void EpochChanged(this ILogger logger, string providerId, long epoch);

    [LoggerMessage(EventId = 133, Level = LogLevel.Warning, Message = "{ProviderId}: sequence gap {From}..{To}")]
    public static partial void SequenceGap(this ILogger logger, string providerId, long from, long to);

    [LoggerMessage(EventId = 134, Level = LogLevel.Error, Message = "{ProviderId}: records {From}..{To} are lost (older than the provider retention, or the provider has no backfill)")]
    public static partial void SequenceLost(this ILogger logger, string providerId, long from, long to);

    [LoggerMessage(EventId = 135, Level = LogLevel.Warning, Message = "{ProviderId}: backfill of {From}..{To} failed (failure {Failure} in a row), retrying with backoff (logged at most every 10 s)")]
    public static partial void BackfillFailed(this ILogger logger, string providerId, long from, long to, int failure, Exception exception);

    [LoggerMessage(EventId = 136, Level = LogLevel.Error, Message = "{ProviderId}: backfill of {From}..{To} is refused (bad credentials?); retrying only at the maximum backoff")]
    public static partial void BackfillNeedsAttention(this ILogger logger, string providerId, long from, long to, Exception exception);

    [LoggerMessage(EventId = 140, Level = LogLevel.Error, Message = "{ProviderId}: processing a received item failed, the item is dropped (logged at most every 10 s)")]
    public static partial void ItemFailed(this ILogger logger, string providerId, Exception exception);

    [LoggerMessage(EventId = 141, Level = LogLevel.Warning, Message = "{ProviderId}: stopped before {Items} received item(s) were enqueued; providers with a sequence re-read them from the checkpoint")]
    public static partial void ProcessingAborted(this ILogger logger, string providerId, long items);

    [LoggerMessage(EventId = 142, Level = LogLevel.Warning, Message = "{ProviderId}: item quarantined ({ReasonCode}): {Reason} (logged at most every 10 s)")]
    public static partial void Quarantined(this ILogger logger, string providerId, string reasonCode, string reason);
}
