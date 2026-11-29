using Aggregator.Core.Cqrs;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Aggregator.Modules.Ticks.Contracts;
using Dapper;
using Npgsql;

namespace Aggregator.Modules.Ticks.Postgres.Queries;

internal sealed class GetObservationTailHandler(NpgsqlDataSource dataSource) : IQueryHandler<GetObservationTailQuery, IReadOnlyList<TradeFields>>
{
    public async Task<IReadOnlyList<TradeFields>> Handle(GetObservationTailQuery query, CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT ticker, price, volume, exchange_time AS ExchangeTime, side, order_type AS OrderType, misc FROM (
                SELECT ticker, price, volume, exchange_time, side, order_type, misc, observation_no
                FROM ticks WHERE provider_id = @Source AND ticker = @Pair AND exchange_time IS NOT NULL
                ORDER BY observation_no DESC LIMIT @Depth
            ) recent ORDER BY observation_no
            """;
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        var rows = await connection.QueryAsync<TradeFields>(new CommandDefinition(sql, query, cancellationToken: cancellationToken));
        return rows.AsList();
    }
}
