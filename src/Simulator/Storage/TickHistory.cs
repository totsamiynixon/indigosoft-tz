using Simulator.Model;

namespace Simulator.Storage;

// The hub holds its lock while taking a snapshot and queuing the first live update.
internal sealed class TickHistory(int retention)
{
    private readonly RingBuffer<MarketTick> _records = new(retention);
    private readonly Dictionary<string, RingBuffer<MarketTick>> _pairs = new();
    private long _lastCursor;

    public IEnumerable<MarketTick> Read(string pair, bool newestFirst)
    {
        for (var i = 0; i < _records.Count; i++)
        {
            var tick = _records[newestFirst ? _records.Count - 1 - i : i];
            if (tick.Ticker == pair) yield return tick;
        }
    }

    public int Count => _records.Count;

    public MarketTick Append(MarketTick tick)
    {
        var nanos = checked((tick.TradedAt.UtcTicks - DateTime.UnixEpoch.Ticks) * 100);
        _lastCursor = Math.Max(nanos, _lastCursor + 1);
        tick = tick with { HistoryCursor = _lastCursor };
        _records.Add(tick);
        if (!_pairs.TryGetValue(tick.Ticker, out var history))
        {
            _pairs[tick.Ticker] = history = new RingBuffer<MarketTick>(50);
        }

        history.Add(tick);
        return tick;
    }

    public IReadOnlyList<MarketTick> Last(string pair) =>
        _pairs.TryGetValue(pair, out var tail) ? Enumerable.Range(0, tail.Count).Select(i => tail[i]).ToArray() : [];

    public MarketTick FromNewest(int skip) => _records[_records.Count - 1 - skip];

    public void Restart()
    {
        _records.Clear();
        _pairs.Clear();
    }
}
