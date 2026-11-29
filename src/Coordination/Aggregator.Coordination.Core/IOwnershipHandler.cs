namespace Aggregator.Coordination.Core;

/// <summary>
/// Implemented by the ingestion supervisor: start/stop reading one provider. Both calls must be idempotent and safe to run for
/// different providers at the same time; for one provider the coordinator never overlaps them. The token of a call is valid for
/// that call only: whatever it starts must not keep it.
/// </summary>
public interface IOwnershipHandler
{
    /// <summary>
    /// This instance became the owner: start reading. Must return quickly (start the loop, do not run it inline).
    /// If it throws, nothing was started: the coordinator gives the provider up and retries later.
    /// <paramref name="cancellationToken"/> is cancelled at shutdown and when the hand-over timeout passes.
    /// </summary>
    Task StartAsync(string providerId, CancellationToken cancellationToken);

    /// <summary>
    /// Graceful hand-over: stop reading, flush what was received, persist the checkpoint, close the socket. The lock is released after this returns.
    /// <paramref name="cancellationToken"/> is the hand-over deadline: when it fires, abandon what is left and return promptly.
    /// </summary>
    Task StopGracefullyAsync(string providerId, CancellationToken cancellationToken);
}
