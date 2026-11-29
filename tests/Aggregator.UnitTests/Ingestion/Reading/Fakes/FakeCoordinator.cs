using System.Collections.Concurrent;
using Aggregator.Coordination.Core;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

internal sealed class FakeCoordinator(ConcurrentQueue<string> events) : IOwnershipCoordinator
{
    public bool Running { get; private set; }

    public bool StopObserved { get; private set; }

    public IReadOnlyCollection<string> ProviderIds { get; private set; } = [];

    public IOwnershipHandler? Handler { get; private set; }

    public TaskCompletionSource? HandoverGate { get; set; }

    public Exception? Crash { get; set; }

    public IReadOnlyCollection<string> Owned => [];

    public async Task RunAsync(IReadOnlyCollection<string> providerIds, IOwnershipHandler handler, CancellationToken cancellationToken)
    {
        ProviderIds = providerIds;
        Handler = handler;
        Running = true;
        if (Crash is not null)
        {
            throw Crash;
        }

        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            StopObserved = true;
            if (HandoverGate is { } gate)
            {
                await gate.Task;
            }

            events.Enqueue("coordinator-finished");
            throw;
        }
    }
}
