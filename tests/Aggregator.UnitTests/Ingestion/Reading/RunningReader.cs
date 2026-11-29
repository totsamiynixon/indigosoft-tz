using Aggregator.Ingestion.Reading;

namespace Aggregator.UnitTests.Ingestion.Reading;

/// <summary>A reader task with its two cancellation levels (stop = graceful, abort = deadline).</summary>
internal sealed class RunningReader(IProviderReader loop) : IAsyncDisposable
{
    private static readonly TimeSpan SafetyNet = TimeSpan.FromSeconds(10);

    private readonly CancellationTokenSource _stop = new();
    private readonly CancellationTokenSource _abort = new();
    private Task? _completion;

    public Task Completion => _completion ??= Task.Run(() => loop.RunAsync(_stop.Token, _abort.Token));

    public RunningReader Start()
    {
        _ = Completion;
        return this;
    }

    /// <summary>Asks the loop to stop without waiting for it.</summary>
    public Task RequestStopAsync() => _stop.CancelAsync();

    public async Task StopAsync()
    {
        await _stop.CancelAsync();
        await Completion.WaitAsync(SafetyNet);
    }

    public Task AbortAsync() => _abort.CancelAsync();

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        await _abort.CancelAsync();
        await Completion.WaitAsync(SafetyNet);
        _stop.Dispose();
        _abort.Dispose();
    }
}
