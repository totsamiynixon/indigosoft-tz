using Microsoft.Extensions.Logging;

namespace Aggregator.Coordination.Postgres;

internal static partial class PostgresCoordinationLog
{
    [LoggerMessage(EventId = 440, Level = LogLevel.Information, Message = "{Instances} live instance(s): fair share is {Target} of {Providers} provider(s)")]
    public static partial void ShareChanged(this ILogger logger, int instances, int target, int providers);

    [LoggerMessage(EventId = 441, Level = LogLevel.Warning, Message = "The lock of provider {ProviderId} was lost (its connection broke) and has been re-acquired; reading continues (repeats of this message are throttled)")]
    public static partial void LockReestablished(this ILogger logger, string providerId);

    [LoggerMessage(EventId = 442, Level = LogLevel.Warning, Message = "The lock of provider {ProviderId} was lost (its connection broke) and another instance holds it now; giving the provider back")]
    public static partial void LockTakenOver(this ILogger logger, string providerId);

    [LoggerMessage(EventId = 443, Level = LogLevel.Warning, Message = "PostgreSQL cannot check for vanished clients here ({Detail}); if an instance dies without closing its connections cleanly, its locks may stay held for up to a minute")]
    public static partial void DisconnectCheckUnsupported(this ILogger logger, string detail);
}
