using Aggregator.Coordination.Core;

namespace Aggregator.IntegrationTests.Coordination;

internal sealed class NodeHandler(string node, Action<string, string> started, Action<string, string> stopped) : IOwnershipHandler
{
    public Task StartAsync(string providerId, CancellationToken cancellationToken)
    {
        started(node, providerId);
        return Task.CompletedTask;
    }

    public async Task StopGracefullyAsync(string providerId, CancellationToken cancellationToken)
    {
        await Task.Delay(TimeSpan.FromMilliseconds(100), cancellationToken); // flushing and persisting the checkpoint
        stopped(node, providerId);
    }
}
