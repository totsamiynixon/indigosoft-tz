using Bogus;
using Simulator.Model;

namespace Simulator.Generation;

/// <summary>The stream hub serializes generation and assignment of trade IDs.</summary>
internal sealed class TickFactory(string[] markets, Randomizer random, TradeNumbers numbers, TradeNumbers? sequences = null)
{
    private static readonly decimal[] MidPrices = [65_000m, 3_000m, 120m];

    public long? ReserveBatch(int count)
    {
        if (count == 0) return null;
        numbers.EnsureAvailable(count);
        return sequences?.Reserve(count);
    }

    public MarketTick Create(DateTimeOffset now, long? sequence = null)
    {
        var market = random.Int(0, markets.Length - 1);
        var midPrice = MidPrices[market];
        var price = decimal.Round(midPrice * (1 + random.Int(-500, 500) / 100_000m), 6);
        var volume = random.Int(1, 2_000_000) / 100_000m;
        return new MarketTick(numbers.Next(), markets[market], price, sequence.HasValue ? random.Int(1, 200) * 10m : volume, now) { TradeSequence = sequence };
    }

    public MarketTick Conflicting(MarketTick original) => original with { Price = original.Price + 0.01m };
}
