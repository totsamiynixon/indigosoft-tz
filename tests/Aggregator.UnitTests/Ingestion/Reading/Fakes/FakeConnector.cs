using System.Collections.Concurrent;
using System.Net.WebSockets;
using Aggregator.Ingestion.Reading.Connections;
using Aggregator.Integrations.Core;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

/// <summary>Answers connect attempts per provider from a script; once the script is used up the server hangs.</summary>
internal sealed class FakeConnector : IWebSocketConnector
{
    private readonly ConcurrentDictionary<string, ConcurrentQueue<ConnectStep>> _scripts = new();
    private readonly ConcurrentDictionary<string, int> _attempts = new();

    public FakeConnector Script(string providerId, params ConnectStep[] steps)
    {
        var queue = _scripts.GetOrAdd(providerId, _ => new ConcurrentQueue<ConnectStep>());
        foreach (var step in steps)
        {
            queue.Enqueue(step);
        }

        return this;
    }

    public int Attempts(string providerId) => _attempts.GetValueOrDefault(providerId);

    public Task<WebSocket> ConnectAsync(ProviderOptions options, IProviderProtocol protocol, CancellationToken cancellationToken)
    {
        _attempts.AddOrUpdate(options.Id, 1, static (_, n) => n + 1);
        var step = _scripts.TryGetValue(options.Id, out var queue) && queue.TryDequeue(out var next) ? next : Connect.Hang();
        return step(cancellationToken);
    }
}
