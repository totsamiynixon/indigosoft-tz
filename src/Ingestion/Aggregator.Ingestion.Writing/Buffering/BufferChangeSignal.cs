namespace Aggregator.Ingestion.Writing.Buffering;

/// <summary>A broadcast "something changed" signal: waiters take <see cref="Next"/> before they check their condition.</summary>
internal sealed class BufferChangeSignal
{
    private TaskCompletionSource _next = Create();

    public Task Next => Volatile.Read(ref _next).Task;

    public void Raise() => Interlocked.Exchange(ref _next, Create()).TrySetResult();

    private static TaskCompletionSource Create() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
