using System.Text.Json;
using Aggregator.Integrations.Core;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Gamma.History;

internal sealed record KrakenTradesPage(string Next, IReadOnlyList<TradeFields> Trades)
{
    public static KrakenTradesPage Parse(JsonElement response, string instrument)
    {
        var result = response.GetProperty("result");
        var next = result.GetProperty("last").GetString();
        if (string.IsNullOrEmpty(next)) throw new InvalidDataException("Missing Kraken cursor.");
        var rows = result.EnumerateObject().Single(property => property.Name != "last").Value;
        var trades = new List<TradeFields>(rows.GetArrayLength());
        foreach (var row in rows.EnumerateArray())
        {
            if (row.ValueKind != JsonValueKind.Array || row.GetArrayLength() < 6)
                throw new InvalidDataException("Kraken history trade requires six fields.");
            if (!TickNormalizer.TryReadDecimal(row[0].GetString(), out var price) || price <= 0 ||
                !TickNormalizer.TryReadDecimal(row[1].GetString(), out var volume) || volume <= 0 ||
                !row[2].TryGetDecimal(out var seconds) || !TimestampConverter.FromUnixSeconds(seconds).IsSuccess ||
                row[3].GetString() is not ("b" or "s") || row[4].GetString() is not ("m" or "l") ||
                row[5].GetString() is not { } misc || misc.Contains('\0'))
                throw new InvalidDataException("Invalid Kraken history trade.");
            trades.Add(new TradeFields(instrument, price, volume, seconds, row[3].GetString()!, row[4].GetString()!, misc));
        }

        return new KrakenTradesPage(next, trades);
    }
}
