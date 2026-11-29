using System.Collections.Concurrent;
using Aggregator.Coordination.Core;

namespace Aggregator.IntegrationTests.Coordination;

/// <summary>
/// Plays the ingestion supervisor for every node: remembers who is reading which provider and records every start and
/// stop in order, so tests can assert hand-over order and that no provider is read by two live nodes at once.
/// </summary>
internal sealed class OwnershipMonitor
{
    private readonly Lock _gate = new();
    private readonly HashSet<(string Node, string Provider)> _reading = [];
    private readonly ConcurrentDictionary<string, byte> _deadNodes = new();
    private readonly ConcurrentQueue<string> _events = new();
    private readonly ConcurrentQueue<string> _violations = new();

    public IReadOnlyList<string> Events => [.. _events];

    /// <summary>Starts of a provider that another live node was still reading.</summary>
    public IReadOnlyList<string> Violations => [.. _violations];

    public IReadOnlyCollection<string> ReadingNow(string node)
    {
        lock (_gate) return _reading.Where(r => r.Node == node).Select(r => r.Provider).ToArray();
    }

    public IOwnershipHandler HandlerFor(string node) => new NodeHandler(node, Started, Stopped);

    /// <summary>A crashed process reads nothing any more, whatever its coordinator object still believes.</summary>
    public void NodeDied(string node)
    {
        _deadNodes[node] = 0;
        lock (_gate) _reading.RemoveWhere(r => r.Node == node);
    }

    private void Started(string node, string provider)
    {
        _events.Enqueue($"{node}:start:{provider}");
        if (_deadNodes.ContainsKey(node))
        {
            return;
        }

        lock (_gate)
        {
            if (_reading.Any(r => r.Provider == provider))
                _violations.Enqueue($"{node} started {provider} while another reader was active");
            _reading.Add((node, provider));
        }
    }

    private void Stopped(string node, string provider)
    {
        _events.Enqueue($"{node}:stop:{provider}");
        lock (_gate) _reading.Remove((node, provider));
    }
}
