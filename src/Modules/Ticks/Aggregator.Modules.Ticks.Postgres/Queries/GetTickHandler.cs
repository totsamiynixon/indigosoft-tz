using Aggregator.Core.Cqrs;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Dapper;
using Npgsql;

namespace Aggregator.Modules.Ticks.Postgres.Queries;

public sealed class GetTickHandler(NpgsqlDataSource dataSource) : IQueryHandler<GetTickQuery, TickDto?>
{
    private const string Sql = $"SELECT {TickRow.Columns} FROM ticks WHERE provider_id = @ProviderId AND trade_id = @TradeId";

    public async Task<TickDto?> Handle(GetTickQuery query, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        var row = await connection.QuerySingleOrDefaultAsync<TickRow>(
            new CommandDefinition(Sql, new { query.ProviderId, query.TradeId }, cancellationToken: cancellationToken));
        return row?.ToDto();
    }
}
