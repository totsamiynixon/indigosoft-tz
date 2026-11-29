using Aggregator.Core.Cqrs;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Dapper;
using Npgsql;

namespace Aggregator.Modules.Ticks.Postgres.Queries;

/// <summary>Keyset-paginated search ordered by (traded_at, provider_id, trade_id), served by <c>ix_ticks_started</c>.</summary>
public sealed class SearchTicksHandler(NpgsqlDataSource dataSource) : IQueryHandler<SearchTicksQuery, TickPage>
{
    private const int MaxLimit = 1000;

    public async Task<TickPage> Handle(SearchTicksQuery query, CancellationToken cancellationToken)
    {
        var limit = Math.Clamp(query.Limit, 1, MaxLimit);
        var (sql, parameters) = Build(query, limit);

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        var rows = (await connection.QueryAsync<TickRow>(new CommandDefinition(sql, parameters, cancellationToken: cancellationToken))).AsList();

        // The extra row only tells that another page exists.
        var hasMore = rows.Count > limit;
        if (hasMore)
        {
            rows.RemoveAt(limit);
        }

        var items = rows.ConvertAll(r => r.ToDto());
        return new TickPage(items, hasMore ? new SearchCursor(items[^1].TradedAtUtc, items[^1].ProviderId, items[^1].TradeId).Encode() : null);
    }

    private static (string Sql, DynamicParameters Parameters) Build(SearchTicksQuery query, int limit)
    {
        var filters = new List<string>();
        var parameters = new DynamicParameters();

        if (query.ProviderId is not null)
        {
            filters.Add("provider_id = @ProviderId");
            parameters.Add("ProviderId", query.ProviderId);
        }

        if (query.FromUtc is { } from)
        {
            filters.Add("traded_at >= @From");
            parameters.Add("From", from.ToUniversalTime());
        }

        if (query.ToUtc is { } to)
        {
            filters.Add("traded_at < @To");
            parameters.Add("To", to.ToUniversalTime());
        }

        if (query.Ticker is not null)
        {
            filters.Add("ticker = @Ticker");
            parameters.Add("Ticker", query.Ticker);
        }

        if (query.After is not null)
        {
            var after = SearchCursor.Decode(query.After);
            filters.Add("(traded_at, provider_id, trade_id) > (@AfterTradedAt, @AfterProviderId, @AfterTradeId)");
            parameters.Add("AfterTradedAt", after.TradedAt.ToUniversalTime());
            parameters.Add("AfterProviderId", after.ProviderId);
            parameters.Add("AfterTradeId", after.TradeId);
        }

        parameters.Add("Take", limit + 1);
        var where = filters.Count == 0 ? "" : "WHERE " + string.Join(" AND ", filters);
        return ($"SELECT {TickRow.Columns} FROM ticks {where} ORDER BY traded_at, provider_id, trade_id LIMIT @Take", parameters);
    }
}
