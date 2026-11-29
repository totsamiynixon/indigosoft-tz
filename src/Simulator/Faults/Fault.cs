using System.Diagnostics.CodeAnalysis;

namespace Simulator.Faults;

/// <summary>
/// One timed fault. Starting it publishes an immutable window with a single atomic write, so readers never lock; a window
/// ends when its timer (driven by the <see cref="TimeProvider"/>) fires or when it is replaced or cleared, which also
/// wakes everyone waiting for it to end.
/// </summary>
internal sealed class Fault<T>(TimeProvider time)
{
    private FaultWindow<T>? _window;

    public bool IsActive => Volatile.Read(ref _window) is { Lifetime.IsCancellationRequested: false };

    public bool TryGet([MaybeNullWhen(false)] out T value)
    {
        if (Volatile.Read(ref _window) is { Lifetime.IsCancellationRequested: false } window)
        {
            value = window.Value;
            return true;
        }

        value = default;
        return false;
    }

    /// <summary>Activates the fault for <paramref name="duration"/>; a fault that is already active is replaced.</summary>
    public void Start(T value, TimeSpan duration) =>
        Interlocked.Exchange(ref _window, new FaultWindow<T>(value, new CancellationTokenSource(duration, time)))?.Lifetime.Cancel();

    public void Clear() => Interlocked.Exchange(ref _window, null)?.Lifetime.Cancel();

    /// <summary>Completes once no window is active; throws when <paramref name="cancellationToken"/> is cancelled first.</summary>
    public async Task WaitUntilEndedAsync(CancellationToken cancellationToken)
    {
        while (Volatile.Read(ref _window) is { Lifetime.IsCancellationRequested: false } window)
        {
            using var either = CancellationTokenSource.CreateLinkedTokenSource(window.Lifetime.Token, cancellationToken);
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, either.Token);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                // The window ended (timer, replacement or reset); look again, a new window may already be open.
            }
        }
    }
}
