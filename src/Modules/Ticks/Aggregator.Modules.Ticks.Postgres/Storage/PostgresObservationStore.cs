using System.Data.Common;
using Aggregator.Core;
using Aggregator.Modules.Ticks.Contracts;
using Dapper;

namespace Aggregator.Modules.Ticks.Postgres.Storage;

/// <summary>Shares the module's transaction, so ticks and their order commit together.</summary>
internal sealed class PostgresObservationStore(NpgsqlUnitOfWork unitOfWork, BatchTables tables)
{
    public async Task<List<TickKey>> AppendAsync(IReadOnlyList<TickRecord> records, CancellationToken cancellationToken)
    {
        if (records.Count == 0)
        {
            return [];
        }

        var transaction = unitOfWork.Transaction;
        var connection = unitOfWork.Connection;
        var inserted = new List<TickKey>(records.Count);
        foreach (var source in records.GroupBy(r => r.ProviderId).OrderBy(g => g.Key, StringComparer.Ordinal))
        {
            // Serialize history reads and position allocation, including during provider handover.
            await connection.ExecuteAsync(new CommandDefinition(
                "SELECT pg_advisory_xact_lock(736021, hashtext(@Source))", new { Source = source.Key },
                transaction, cancellationToken: cancellationToken));

            inserted.AddRange(await InsertAsync(connection, transaction, source.Key, source.ToArray(), cancellationToken));
        }

        return inserted;
    }

    private Task<IEnumerable<TickKey>> InsertAsync(DbConnection connection, DbTransaction transaction, string source,
        TickRecord[] ticks, CancellationToken cancellationToken)
    {
        var sql = $"""
            WITH tail AS (
              SELECT coalesce(max(observation_no), 0) AS last FROM ticks
              WHERE provider_id = @Source AND observation_no IS NOT NULL
            )
            INSERT INTO {tables.Valid} (provider_id, trade_id, ticker, price, volume, traded_at, received_at, content_hash, observation_no, exchange_time, side, order_type, misc)
            SELECT @Source, r.id, r.ticker, r.price, r.volume, r.traded_at, r.received_at, r.hash, tail.last + r.ordinal,
                   r.exchange_time, r.side, r.order_type, r.misc
            FROM tail, unnest(@Ids, @Tickers, @Prices, @Volumes, @Times, @Received, @Hashes, @ExchangeTimes, @Sides, @Orders, @Misc)
              WITH ORDINALITY AS r(id, ticker, price, volume, traded_at, received_at, hash, exchange_time, side, order_type, misc, ordinal)
            ON CONFLICT {tables.ValidKey} DO NOTHING
            RETURNING provider_id AS ProviderId, trade_id AS TradeId
            """;
        return connection.QueryAsync<TickKey>(new CommandDefinition(sql, new
        {
            Source = source,
            Ids = ticks.Select(r => r.TradeId).ToArray(),
            Tickers = ticks.Select(r => r.Ticker).ToArray(),
            Prices = ticks.Select(r => r.Price).ToArray(),
            Volumes = ticks.Select(r => r.Volume).ToArray(),
            Times = ticks.Select(r => r.TimestampUtc.UtcDateTime).ToArray(),
            Received = ticks.Select(r => r.ReceivedAtUtc.UtcDateTime).ToArray(),
            ExchangeTimes = ticks.Select(r => r.Observation!.ExchangeTime).ToArray(),
            Sides = ticks.Select(r => r.Observation!.Side).ToArray(),
            Orders = ticks.Select(r => r.Observation!.OrderType).ToArray(),
            Misc = ticks.Select(r => r.Observation!.Misc).ToArray(),
            Hashes = ticks.Select(r => TradeValues.ContentHash(r.Ticker, r.Price, r.Volume, r.TimestampUtc)).ToArray(),
        }, transaction, cancellationToken: cancellationToken));
    }
}
