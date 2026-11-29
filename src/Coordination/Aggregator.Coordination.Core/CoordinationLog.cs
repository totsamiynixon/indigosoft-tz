using Microsoft.Extensions.Logging;

namespace Aggregator.Coordination.Core;

internal static partial class CoordinationLog
{
    [LoggerMessage(EventId = 400, Level = LogLevel.Information, Message = "Coordination started: instance {InstanceId}, {Providers} provider(s)")]
    public static partial void Started(this ILogger logger, string instanceId, int providers);

    [LoggerMessage(EventId = 401, Level = LogLevel.Information, Message = "Coordination stopped: every owned provider was handed over")]
    public static partial void Stopped(this ILogger logger);

    [LoggerMessage(EventId = 402, Level = LogLevel.Error, Message = "Releasing the coordinator's own resources failed; every provider was handed over before")]
    public static partial void ResourcesNotReleased(this ILogger logger, Exception exception);

    [LoggerMessage(EventId = 410, Level = LogLevel.Information, Message = "Acquired provider {ProviderId} and started reading it")]
    public static partial void Acquired(this ILogger logger, string providerId);

    [LoggerMessage(EventId = 411, Level = LogLevel.Information, Message = "Released provider {ProviderId} ({Reason})")]
    public static partial void Released(this ILogger logger, string providerId, ReleaseReason reason);

    [LoggerMessage(EventId = 412, Level = LogLevel.Error, Message = "Could not start reading provider {ProviderId}; its lock was released, the start is retried next cycle (repeats of this message are throttled)")]
    public static partial void StartFailed(this ILogger logger, Exception exception, string providerId);

    [LoggerMessage(EventId = 413, Level = LogLevel.Warning, Message = "Provider {ProviderId} did not stop within the hand-over timeout; releasing it anyway")]
    public static partial void HandoverTimedOut(this ILogger logger, Exception? exception, string providerId);

    [LoggerMessage(EventId = 414, Level = LogLevel.Error, Message = "Stopping provider {ProviderId} failed; releasing it anyway")]
    public static partial void HandoverFailed(this ILogger logger, Exception exception, string providerId);

    [LoggerMessage(EventId = 415, Level = LogLevel.Warning, Message = "Releasing the lock of provider {ProviderId} failed (its connection is probably gone already)")]
    public static partial void ReleaseFailed(this ILogger logger, Exception exception, string providerId);

    [LoggerMessage(EventId = 416, Level = LogLevel.Error, Message = "Provider {ProviderId} is still stopping {Waited} after the hand-over began and ignores its deadline; releasing it anyway (the old reader may still run, which is safe: writes are idempotent)")]
    public static partial void HandoverAbandoned(this ILogger logger, string providerId, TimeSpan waited);

    [LoggerMessage(EventId = 417, Level = LogLevel.Warning, Message = "The abandoned stop of provider {ProviderId} has finally returned")]
    public static partial void AbandonedStopFinished(this ILogger logger, string providerId);

    [LoggerMessage(EventId = 418, Level = LogLevel.Error, Message = "The abandoned stop of provider {ProviderId} has finally failed")]
    public static partial void AbandonedStopFailed(this ILogger logger, Exception exception, string providerId);

    [LoggerMessage(EventId = 430, Level = LogLevel.Warning, Message = "Coordination cycle failed ({FailedCycles} in a row); owned providers keep running, retrying (repeats of this message are throttled)")]
    public static partial void CycleFailed(this ILogger logger, Exception exception, int failedCycles);

    [LoggerMessage(EventId = 431, Level = LogLevel.Information, Message = "Coordination recovered after {FailedCycles} failed cycle(s)")]
    public static partial void CycleRecovered(this ILogger logger, int failedCycles);
}
