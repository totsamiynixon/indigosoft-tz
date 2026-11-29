using Aggregator.Core.Cqrs;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Dapper;
using Npgsql;

namespace Aggregator.Modules.Ticks.Postgres.Queries;

internal sealed class GetLatestTradeHandler(NpgsqlDataSource dataSource) : IQueryHandler<GetLatestTradeQuery, HistoryAnchor?>
{
    public async Task<HistoryAnchor?> Handle(GetLatestTradeQuery query, CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT trade_id AS TradeId, traded_at AS TradedAt FROM ticks WHERE provider_id = @Source AND ticker = @Pair
            ORDER BY traded_at DESC, length(trade_id) DESC, trade_id DESC LIMIT 1
            """;
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        var row = await connection.QuerySingleOrDefaultAsync<HistoryAnchorRow>(new CommandDefinition(sql, query, cancellationToken: cancellationToken));
        return row is null ? null : new HistoryAnchor(row.TradeId, row.TradedAt);
    }

}
