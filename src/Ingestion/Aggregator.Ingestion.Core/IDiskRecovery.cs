namespace Aggregator.Ingestion.Core;

public interface IDiskRecovery
{
    Task WaitUntilDrainedAsync(CancellationToken cancellationToken);
}
