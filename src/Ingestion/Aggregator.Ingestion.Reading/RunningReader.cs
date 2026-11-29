namespace Aggregator.Ingestion.Reading;

internal sealed class RunningReader(IProviderReader reader, CancellationTokenSource stop, CancellationTokenSource abort)
{
    public volatile IProviderReader Current = reader;
    public CancellationTokenSource Stop { get; } = stop;
    public CancellationTokenSource Abort { get; } = abort;
    public Task Completion { get; set; } = Task.CompletedTask;
}
