using System.Collections.Concurrent;
using Simulator.Model;

namespace Simulator.Storage;

internal sealed class SentLedger(int capacity)
{
    private readonly ConcurrentQueue<long> _ids = new();
    private int _count;

    public void Add(MarketTick trade)
    {
        _ids.Enqueue(trade.TradeId);
        if (++_count > capacity)
        {
            _ids.TryDequeue(out _);
            _count--;
        }
    }

    public long[] TradeIds() => _ids.ToArray();
}
