using Aggregator.Coordination.Core;

namespace Aggregator.UnitTests.Coordination.Fakes;

internal sealed class RecordingHandler(string owner, Journal journal) : IOwnershipHandler
{
    public Func<string, CancellationToken, Task>? OnStop { get; set; }

    public Func<string, Task>? OnStart { get; set; }

    public async Task StartAsync(string providerId, CancellationToken cancellationToken)
    {
        if (OnStart is not null)
        {
            await OnStart(providerId);
        }

        journal.Add($"{owner}:start:{providerId}");
    }

    public async Task StopGracefullyAsync(string providerId, CancellationToken cancellationToken)
    {
        journal.Add($"{owner}:stop:{providerId}");
        if (OnStop is not null)
        {
            await OnStop(providerId, cancellationToken);
        }
    }
}
