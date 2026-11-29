using Aggregator.Core.Cqrs;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Aggregator.Modules.Ticks.Contracts;
using Dapper;
using Npgsql;

namespace Aggregator.Modules.Ticks.Postgres.Queries;

public sealed class GetCheckpointsHandler(NpgsqlDataSource dataSource)
    : IQueryHandler<GetCheckpointsQuery, IReadOnlyDictionary<string, SequenceCheckpoint>>
{
    private const string Sql = "SELECT provider_id, epoch, seq FROM provider_checkpoints";

    public async Task<IReadOnlyDictionary<string, SequenceCheckpoint>> Handle(
        GetCheckpointsQuery query, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        var rows = await connection.QueryAsync<(string ProviderId, long Epoch, long Seq)>(
            new CommandDefinition(Sql, cancellationToken: cancellationToken));
        return rows.ToDictionary(r => r.ProviderId, r => new SequenceCheckpoint(r.Epoch, r.Seq));
    }
}
