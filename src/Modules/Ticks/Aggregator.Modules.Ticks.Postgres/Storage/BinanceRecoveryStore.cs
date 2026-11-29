using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Dapper;
using Npgsql;

namespace Aggregator.Modules.Ticks.Postgres.Storage;

internal sealed class BinanceRecoveryStore(NpgsqlDataSource db, BatchTables tables) : IBinanceRecoveryStore
{
    public async Task<BinanceRecoveryRange?> OpenAsync(string source, string instrument, long? fromId, long? untilId, Guid generation, CancellationToken ct)
    {
        const string sql = """
            INSERT INTO binance_recovery(provider_id, instrument, from_id, until_id, generation)
            SELECT @source, @instrument, candidate, @untilId, @generation FROM
              (SELECT coalesce(@fromId::bigint, (SELECT from_id FROM binance_recovery
                WHERE provider_id=@source AND instrument=@instrument)) AS candidate) s
            WHERE candidate IS NOT NULL
            ON CONFLICT (provider_id, instrument) DO UPDATE
            SET from_id=least(binance_recovery.from_id, excluded.from_id), until_id=greatest(binance_recovery.until_id, excluded.until_id), generation=excluded.generation
            RETURNING from_id AS FromId, until_id AS UntilId
            """;
        await using var connection = await db.OpenConnectionAsync(ct);
        return await connection.QuerySingleOrDefaultAsync<BinanceRecoveryRange>(new CommandDefinition(sql,
            new { source, instrument, fromId, untilId, generation }, cancellationToken: ct));
    }

    public async Task<bool> PageStoredAsync(string source, IReadOnlyList<TickRecord> records, IReadOnlyList<RejectedRecord> rejected, CancellationToken ct)
    {
        var quarantine = tables == BatchTables.Unified ? "ingest_results" : "rejected_ticks";
        var sql = $"""
            SELECT NOT EXISTS (
                SELECT FROM unnest(@ids::text[], @symbols::text[], @prices::numeric[], @volumes::numeric[],
                                   @times::timestamptz[], @versions::text[], @hashes::bigint[]) v(id,symbol,price,volume,ts,payload,hash)
                WHERE NOT EXISTS (SELECT FROM ticks WHERE provider_id=@source AND trade_id=v.id
                    AND ticker=v.symbol AND price=v.price AND volume=v.volume AND traded_at=v.ts)
                  AND NOT EXISTS (SELECT FROM {quarantine} WHERE provider_id=@source AND payload_hash=v.hash
                    AND reason_code IN (@conflict, @poison) AND raw_payload=v.payload))
              AND NOT EXISTS (SELECT FROM unnest(@payloads::text[], @codes::text[]) q(payload,code)
                WHERE NOT EXISTS (SELECT FROM {quarantine} WHERE provider_id=@source
                    AND reason_code=q.code AND raw_payload=q.payload))
            """;
        await using var connection = await db.OpenConnectionAsync(ct);
        var versions = records.Select(r => r.MarketPayload()).ToArray();
        return await connection.ExecuteScalarAsync<bool>(new CommandDefinition(sql, new { source, ids = records.Select(r => r.TradeId).ToArray(),
            symbols = records.Select(r => r.Ticker).ToArray(), prices = records.Select(r => r.Price).ToArray(),
            volumes = records.Select(r => r.Volume).ToArray(), times = records.Select(r => r.TimestampUtc.UtcDateTime).ToArray(),
            versions, hashes = versions.Select(BatchWriteSteps.PayloadHash).ToArray(),
            conflict = RejectReasonCodes.Conflict, poison = RejectReasonCodes.Poison,
            payloads = rejected.Select(r => r.RawPayload).ToArray(), codes = rejected.Select(r => r.ReasonCode).ToArray() }, cancellationToken: ct));
    }

    public async Task<bool> ConfirmAsync(string source, string instrument, Guid generation, long lastId, bool finished, CancellationToken ct)
    {
        const string filter = " WHERE provider_id=@source AND instrument=@instrument AND generation=@generation";
        var sql = finished ? "DELETE FROM binance_recovery" : "UPDATE binance_recovery SET from_id=greatest(from_id,@lastId)";
        await using var connection = await db.OpenConnectionAsync(ct);
        return await connection.ExecuteAsync(new CommandDefinition(sql + filter,
            new { source, instrument, generation, lastId }, cancellationToken: ct)) == 1;
    }
}
