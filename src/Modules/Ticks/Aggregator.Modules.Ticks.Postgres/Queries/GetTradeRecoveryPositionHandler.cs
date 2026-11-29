using Aggregator.Core.Cqrs;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Dapper;
using Npgsql;

namespace Aggregator.Modules.Ticks.Postgres.Queries;

internal sealed class GetTradeRecoveryPositionHandler(NpgsqlDataSource dataSource) : IQueryHandler<GetTradeRecoveryPositionQuery, TradeRecoveryPosition>
{
    public async Task<TradeRecoveryPosition> Handle(GetTradeRecoveryPositionQuery query, CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT first_seq AS CollectionStart, coalesce(seq, first_seq-1) AS Confirmed,
                greatest(upper(range_merge(confirmed_ranges))-1, first_seq-1) AS HighestKnown,
                ARRAY(SELECT lower(span) FROM trade_recovery_gaps WHERE provider_id = @Source ORDER BY lower(span)) AS Starts,
                ARRAY(SELECT upper(span)-1 FROM trade_recovery_gaps WHERE provider_id = @Source ORDER BY lower(span)) AS Ends
            FROM trade_collection_starts LEFT JOIN provider_checkpoints USING (provider_id) WHERE provider_id = @Source
            """;
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        var row = await connection.QuerySingleOrDefaultAsync<TradeCoverageRow>(
            new CommandDefinition(sql, query, cancellationToken: cancellationToken));
        return row is null ? new TradeRecoveryPosition(null, 0, 0, []) :
            new TradeRecoveryPosition(row.CollectionStart, row.Confirmed, row.HighestKnown,
                row.Starts.Zip(row.Ends, (first, last) => new MissingTradeRange(first, last)).ToArray());
    }
}
