using Bogus;
using Microsoft.Extensions.Options;
using Simulator.Faults;
using Simulator.Model;
using Simulator.Storage;

namespace Simulator.Generation;

/// <summary>
/// Turns elapsed time into the records due on this tick: new trades at the configured rate (times the burst multiplier) and,
/// while those faults are active, duplicate and conflicting re-sends. Everything produced is stamped by the history and
/// noted in the ledger. Not thread-safe: the hub's lock serialises every call.
/// </summary>
internal sealed class TrafficGenerator(
    TickFactory factory,
    TickHistory history,
    SentLedger ledger,
    FaultState faults,
    Randomizer random,
    IOptions<SimulatorOptions> options)
{
    /// <summary>Re-sends pick from this many of the newest records.</summary>
    private const int ResendWindow = 1_000;

    private readonly Queue<(MarketTick Trade, DateTimeOffset PublishAt)> _delayed = new();
    private double _carry;

    /// <returns>The records to send to subscribed clients, in order. A duplicate is a record that was sent before.</returns>
    public List<MarketTick> Produce(TimeSpan elapsed, DateTimeOffset now)
    {
        var accrued = _carry + options.Value.Rate * faults.RateMultiplier * elapsed.TotalSeconds;
        var due = (int)accrued;
        var first = factory.ReserveBatch(due);
        _carry = accrued - due;

        var duplicateRate = faults.DuplicateRate;
        var conflictRate = faults.ConflictRate;
        var records = new List<MarketTick>(due);
        while (_delayed.TryPeek(out var pending) && pending.PublishAt <= now)
        {
            var published = history.Append(_delayed.Dequeue().Trade);
            ledger.Add(published);
            records.Add(published);
        }
        for (var i = 0; i < due; i++)
        {
            var tick = factory.Create(now, first + i);
            if (tick.TradeSequence % 100 == 0 && options.Value.BlockPublicationDelay > TimeSpan.Zero)
            {
                _delayed.Enqueue((tick, now + options.Value.BlockPublicationDelay));
                continue;
            }
            tick = history.Append(tick);
            ledger.Add(tick);
            records.Add(tick);

            if (duplicateRate > 0 && random.Double() < duplicateRate && RandomRecent() is { } duplicate)
            {
                records.Add(duplicate);
            }

            if (conflictRate > 0 && random.Double() < conflictRate && RandomRecent() is { } original)
            {
                var correction = factory.Conflicting(original);
                records.Add(correction);
            }
        }

        return records;
    }

    private MarketTick? RandomRecent() =>
        history.Count == 0 ? null : history.FromNewest(random.Int(0, Math.Min(history.Count, ResendWindow) - 1));
}
