namespace Aggregator.Ingestion.Reading.Connections;

internal enum FailureKind
{
    /// <summary>Connection refused, handshake 503, close, stall, parser bug: back off exponentially.</summary>
    Transient,

    /// <summary>HTTP 429: wait at least Retry-After.</summary>
    RateLimited,

    /// <summary>401/403 or a fatal provider notice: do not hammer, a human must fix it.</summary>
    Fatal,
}
