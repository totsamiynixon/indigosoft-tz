using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Core.History;

public static class SnapshotOverlap
{
    // KMP prefix lengths keep repeated identical fields linear in history + snapshot size.
    public static int Length(IReadOnlyList<TradeFields> history, IReadOnlyList<TradeFields> snapshot)
    {
        if (snapshot.Count == 0)
        {
            return 0;
        }

        var prefix = new int[snapshot.Count];
        for (var i = 1; i < snapshot.Count; i++)
        {
            prefix[i] = Extend(prefix[i - 1], snapshot[i]);
        }

        var matched = 0;
        foreach (var trade in history)
        {
            matched = Extend(matched, trade);
        }

        return matched;

        int Extend(int length, TradeFields trade)
        {
            while (length > 0 && (length == snapshot.Count || snapshot[length] != trade))
            {
                length = prefix[length - 1];
            }

            return snapshot[length] == trade ? length + 1 : length;
        }
    }
}
