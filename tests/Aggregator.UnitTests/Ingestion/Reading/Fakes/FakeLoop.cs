using Aggregator.Ingestion.Reading;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

internal sealed class FakeLoop(Exception? crash) : IProviderReader
{
    private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _stopCount;

    public Task Started => _started.Task;

    public TaskCompletionSource? FlushGate { get; set; }

    public bool StopRequested { get; private set; }

    public bool AbortRequested { get; private set; }

    public bool IsConnected => !Completed && _started.Task.IsCompleted;

    public bool Completed { get; private set; }

    public int StopCount => _stopCount;

    public async Task RunAsync(CancellationToken stop, CancellationToken abort)
    {
        _started.SetResult();
        if (crash is not null)
        {
            throw crash;
        }

        await using (stop.Register(() => { StopRequested = true; Interlocked.Increment(ref _stopCount); }))
        await using (abort.Register(() => AbortRequested = true))
        {
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, stop);
            }
            catch (OperationCanceledException)
            {
                // Stop requested: flush what was received.
            }

            if (FlushGate is { } gate)
            {
                await gate.Task.WaitAsync(abort).ContinueWith(static _ => { }, TaskScheduler.Default);
            }
        }

        Completed = true;
    }
}
