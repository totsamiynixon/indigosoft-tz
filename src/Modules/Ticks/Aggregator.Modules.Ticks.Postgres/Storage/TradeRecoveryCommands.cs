using Aggregator.Modules.Ticks.Contracts.Recovery;
using Dapper;
using Npgsql;

namespace Aggregator.Modules.Ticks.Postgres.Storage;

// Each command is one PostgreSQL statement and one transaction. Only the data writer confirms receipt.
internal sealed class TradeRecoveryCommands(NpgsqlDataSource database) : ITradeRecoveryCommands
{
    public async Task ExecuteAsync(StartTradeCollectionCommand command, CancellationToken ct)
    {
        await using var connection = await database.OpenConnectionAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition(
            "SELECT ticks.start_trade_collection(@Source, @Instrument, @FirstSequence)", command, cancellationToken: ct));
    }

    public async Task<TradeGapAttempt?> ExecuteAsync(ClaimTradeGapCommand command, CancellationToken ct)
    {
        const string sql = """
            WITH due AS (
                SELECT id FROM trade_recovery_gaps WHERE provider_id = @Source AND next_attempt <= now()
                ORDER BY next_attempt, id LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE trade_recovery_gaps g SET lease = @Lease, next_attempt = now() + @LeaseDuration,
                attempts = attempts + 1, last_attempt_at = now()
            FROM due WHERE g.id = due.id
            RETURNING g.id, lower(g.span) AS First, upper(g.span)-1 AS Last, empty_attempts AS EmptyAttempts
            """;
        await using var connection = await database.OpenConnectionAsync(ct);
        return await connection.QuerySingleOrDefaultAsync<TradeGapAttempt>(new CommandDefinition(sql, command, cancellationToken: ct));
    }

    public async Task ExecuteAsync(FinishTradeGapCommand command, CancellationToken ct)
    {
        const string sql = """
            UPDATE trade_recovery_gaps SET
                status = CASE WHEN @Empty AND first_empty_at + @EmptyLifetime <= now() THEN 'suspended' ELSE @State END,
                next_attempt = CASE
                    WHEN @Empty AND first_empty_at + @EmptyLifetime <= now() THEN NULL
                    WHEN @Empty THEN least(now() + @RetryDelay, coalesce(first_empty_at, now()) + @EmptyLifetime)
                    ELSE now() + @RetryDelay END,
                empty_attempts = empty_attempts + CASE WHEN @Empty THEN 1 ELSE 0 END,
                first_empty_at = CASE WHEN @Empty THEN coalesce(first_empty_at, now()) ELSE first_empty_at END,
                lease = NULL
            WHERE id = @Id AND lease = @Lease
            """;
        var state = command.Outcome switch {
            TradePageOutcome.Empty => "empty", TradePageOutcome.Received => "progress",
            TradePageOutcome.Unavailable => "unavailable", _ => throw new ArgumentOutOfRangeException(nameof(command))
        };
        await using var connection = await database.OpenConnectionAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition(sql, new {
            command.Id, command.Lease, Empty = command.Outcome == TradePageOutcome.Empty, State = state,
            command.EmptyLifetime, command.RetryDelay
        }, cancellationToken: ct));
    }
}
