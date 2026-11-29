using System.Collections.Concurrent;

namespace Aggregator.UnitTests.Coordination.Fakes;

/// <summary>Ordered, thread-safe journal of everything that happened, as "owner:action:provider" lines.</summary>
internal sealed class Journal
{
    private readonly ConcurrentQueue<string> _lines = new();

    public IReadOnlyList<string> Lines => [.. _lines];

    public void Add(string line) => _lines.Enqueue(line);

    public int IndexOf(string line) => Lines.ToList().IndexOf(line);
}
