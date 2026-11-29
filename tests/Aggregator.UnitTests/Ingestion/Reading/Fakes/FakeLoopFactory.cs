using System.Collections.Concurrent;
using Aggregator.Ingestion.Reading;
using Aggregator.Integrations.Core;

namespace Aggregator.UnitTests.Ingestion.Reading.Fakes;

internal sealed class FakeLoopFactory : IProviderReaderFactory
{
    private readonly ConcurrentDictionary<string, ConcurrentQueue<FakeLoop>> _created = new();

    public Exception? Crash { get; set; }

    public IProviderReader Create(ProviderOptions options)
    {
        var loop = new FakeLoop(Crash);
        _created.GetOrAdd(options.Id, _ => new()).Enqueue(loop);
        return loop;
    }

    public FakeLoop Loop(string id) => _created[id].Last();

    public int CreatedCount(string id) => _created.TryGetValue(id, out var loops) ? loops.Count : 0;
}
