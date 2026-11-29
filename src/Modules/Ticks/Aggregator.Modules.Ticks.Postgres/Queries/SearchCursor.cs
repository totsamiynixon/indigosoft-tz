using System.Buffers.Text;
using System.Text.Json;

namespace Aggregator.Modules.Ticks.Postgres.Queries;

/// <summary>Opaque keyset cursor: the sort key (traded_at, provider_id, trade_id) of the last row of a page, as base64url JSON.</summary>
internal sealed record SearchCursor(DateTimeOffset TradedAt, string ProviderId, string TradeId)
{
    public string Encode() => Base64Url.EncodeToString(JsonSerializer.SerializeToUtf8Bytes(this));

    /// <exception cref="ArgumentException">The text is not a cursor produced by <see cref="Encode"/>.</exception>
    public static SearchCursor Decode(string text)
    {
        try
        {
            if (JsonSerializer.Deserialize<SearchCursor>(Base64Url.DecodeFromChars(text)) is { ProviderId: not null, TradeId: not null } cursor)
            {
                return cursor;
            }
        }
        catch (Exception ex) when (ex is FormatException or JsonException)
        {
            throw new ArgumentException("Invalid cursor.", nameof(text), ex);
        }

        throw new ArgumentException("Invalid cursor.", nameof(text));
    }
}
