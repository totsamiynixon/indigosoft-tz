namespace Aggregator.Ingestion.Reading;

internal sealed class ProviderSlot
{
    public SemaphoreSlim Gate { get; } = new(1, 1);

    public volatile RunningReader? Running;
}
