using System.IO.Hashing;
using System.Text.Json;
using System.Text;
using Aggregator.Core;
using Aggregator.Modules.Ticks.Contracts;
using Dapper;

namespace Aggregator.Modules.Ticks.Postgres.Storage;

public sealed class BatchWriteSteps(NpgsqlUnitOfWork unitOfWork, BatchTables tables)
{
    private readonly PostgresObservationStore observations = new(unitOfWork, tables);
    public Npgsql.NpgsqlTransaction Transaction => unitOfWork.Transaction;
    internal IReadOnlyList<TickRecord>? InsertedTrades { get; private set; }

    private readonly string InsertTicksSql = $"""
        INSERT INTO {tables.Valid} (provider_id, trade_id, ticker, price, volume, traded_at, received_at, content_hash, trade_seq)
        SELECT * FROM unnest(@ProviderIds, @TradeIds, @Tickers, @Prices, @Volumes, @TradedAt, @ReceivedAt, @ContentHashes, @TradeSequences::bigint[])
        ON CONFLICT {tables.ValidKey} DO NOTHING
        RETURNING provider_id AS ProviderId, trade_id AS TradeId
        """;

    // Of the keys the insert skipped: the ones stored with another content hash. The rest were stored with the same content.
    private const string FindConflictsSql = """
        SELECT c.provider_id AS ProviderId, c.trade_id AS TradeId
        FROM ticks c
        JOIN unnest(@ProviderIds, @TradeIds, @ContentHashes) AS k(provider_id, trade_id, content_hash)
          ON c.provider_id = k.provider_id AND c.trade_id = k.trade_id
        WHERE c.content_hash <> k.content_hash
        """;

    private const string InsertQuarantineSql = """
        INSERT INTO rejected_ticks (provider_id, payload_hash, reason_code, reason, raw_payload, received_at, trade_seq)
        SELECT * FROM unnest(@ProviderIds, @PayloadHashes, @ReasonCodes, @Reasons, @Payloads, @ReceivedAt, @RejectionSequences::bigint[])
        ON CONFLICT (provider_id, payload_hash, reason_code) DO NOTHING
        """;

    public const string UpsertCheckpointsSql = """
        INSERT INTO provider_checkpoints AS t (provider_id, epoch, seq)
        SELECT * FROM unnest(@CheckpointProviders, @Epochs, @Seqs)
        ON CONFLICT (provider_id) DO UPDATE SET
          epoch = EXCLUDED.epoch,
          seq = EXCLUDED.seq,
          updated_at = now()
        WHERE (EXCLUDED.epoch, EXCLUDED.seq) > (t.epoch, t.seq)
        """;

    private const string ConflictMessage = "Same trade ID with different content; the first record was kept.";

    public async Task<TickWriteResult> StoreTicksAsync(IEnumerable<TickRecord> records, IEnumerable<RejectedRecord> rejected,
        DateTimeOffset now, CancellationToken cancellationToken)
    {
        await LabWriteDelay.WaitAsync(cancellationToken);
        var quarantine = new List<RejectedRecord>(rejected);
        var candidates = new Dictionary<TickKey, TickCandidate>();
        var observationsInOrder = new List<TickRecord>();
        var duplicates = 0;
        var conflicts = 0;

        foreach (var record in records)
        {
            if (TradeValues.Validate(record.TradeId, record.Ticker, record.Price, record.Volume, record.TimestampUtc, now) is { } violation)
            {
                quarantine.Add(Reject(record, violation.Code, violation.Message));
                continue;
            }

            var incoming = new TickCandidate(record, TradeValues.ContentHash(record.Ticker, record.Price, record.Volume, record.TimestampUtc, record.TradeSequence));
            if (!candidates.TryGetValue(record.Key, out var first))
            {
                candidates.Add(record.Key, incoming);
                if (record.Observation is not null)
                {
                    observationsInOrder.Add(record);
                }
            }
            else if (first.ContentHash == incoming.ContentHash)
            {
                duplicates++;
            }
            else
            {
                conflicts++;
                quarantine.Add(Reject(record, RejectReasonCodes.Conflict, ConflictMessage));
            }
        }

        // Rows are written ordered by key and the statements always run in the same order (Ticks, quarantine, checkpoints),
        // so concurrent batches that share keys take their row locks in the same order and wait for each other instead of deadlocking.
        var pending = candidates.Values.Where(c => c.Record.Observation is null)
            .OrderBy(c => c.Record.ProviderId, StringComparer.Ordinal)
            .ThenBy(c => c.Record.TradeId, StringComparer.Ordinal)
            .ToList();
        var inserted = await InsertTicksAsync(pending, cancellationToken);

        inserted.AddRange(await observations.AppendAsync(observationsInOrder, cancellationToken));
        var insertedKeys = inserted.ToHashSet();
        var skipped = candidates.Values.Where(c => !insertedKeys.Contains(c.Record.Key)).ToList();
        var storedWithOtherContent = await FindConflictsAsync(skipped, cancellationToken);
        foreach (var candidate in skipped)
        {
            if (storedWithOtherContent.Contains(candidate.Record.Key))
            {
                conflicts++;
                quarantine.Add(Reject(candidate.Record, RejectReasonCodes.Conflict, ConflictMessage));
            }
            else
            {
                duplicates++;
            }
        }

        if (LabTrace.Enabled || AggregatorTelemetry.ReceiveToCommitMs.Enabled)
            InsertedTrades = inserted.Select(key => candidates[key].Record).ToArray();

        return new TickWriteResult(new BatchOutcome(inserted.Count, duplicates, conflicts, quarantine.Count), quarantine)
        {
            InsertedTrades = this.InsertedTrades
        };
    }

    private async Task<List<TickKey>> InsertTicksAsync(List<TickCandidate> pending, CancellationToken cancellationToken)
    {
        if (pending.Count == 0)
        {
            return [];
        }

        var inserted = await unitOfWork.Connection.QueryAsync<TickKey>(Command(
            InsertTicksSql,
            new
            {
                ProviderIds = pending.Select(c => c.Record.ProviderId).ToArray(),
                TradeIds = pending.Select(c => c.Record.TradeId).ToArray(),
                Tickers = pending.Select(c => c.Record.Ticker).ToArray(),
                Prices = pending.Select(c => c.Record.Price).ToArray(),
                Volumes = pending.Select(c => c.Record.Volume).ToArray(),
                TradedAt = pending.Select(c => c.Record.TimestampUtc.ToUniversalTime()).ToArray(),
                ReceivedAt = pending.Select(c => c.Record.ReceivedAtUtc.ToUniversalTime()).ToArray(),
                TradeSequences = pending.Select(c => c.Record.TradeSequence).ToArray(),
                ContentHashes = pending.Select(c => c.ContentHash).ToArray(),
            },
            cancellationToken));
        return inserted.AsList();
    }

    private async Task<HashSet<TickKey>> FindConflictsAsync(List<TickCandidate> skipped, CancellationToken cancellationToken)
    {
        if (skipped.Count == 0)
        {
            return [];
        }

        var conflicting = await unitOfWork.Connection.QueryAsync<TickKey>(Command(
            FindConflictsSql,
            new
            {
                ProviderIds = skipped.Select(c => c.Record.ProviderId).ToArray(),
                TradeIds = skipped.Select(c => c.Record.TradeId).ToArray(),
                ContentHashes = skipped.Select(c => c.ContentHash).ToArray(),
            },
            cancellationToken));
        return conflicting.ToHashSet();
    }

    public async Task StoreRejectedAsync(List<RejectedRecord> quarantine, CancellationToken cancellationToken)
    {
        if (quarantine.Count == 0)
        {
            return;
        }

        await unitOfWork.Connection.ExecuteAsync(Command(InsertQuarantineSql, RejectionParameters(quarantine), cancellationToken));
    }

    internal static long PayloadHash(string payload) => unchecked((long)XxHash64.HashToUInt64(Encoding.UTF8.GetBytes(payload)));

    public static DynamicParameters RejectionParameters(IReadOnlyList<RejectedRecord> quarantine)
    {
        var rows = quarantine
            .Select(r => (Record: r, PayloadHash: PayloadHash(r.TradeSequence is { } seq ? FormattableString.Invariant($"{seq}:{r.RawPayload}") : r.RawPayload)))
            .OrderBy(r => r.Record.ProviderId, StringComparer.Ordinal)
            .ThenBy(r => r.PayloadHash)
            .ThenBy(r => r.Record.ReasonCode, StringComparer.Ordinal)
            .ToList();
        return new DynamicParameters(new
        {
            ProviderIds = rows.Select(r => r.Record.ProviderId).ToArray(),
            RejectionSequences = rows.Select(r => r.Record.TradeSequence).ToArray(),
            PayloadHashes = rows.Select(r => r.PayloadHash).ToArray(),
            ReasonCodes = rows.Select(r => r.Record.ReasonCode).ToArray(),
            Reasons = rows.Select(r => r.Record.Reason).ToArray(),
            Payloads = rows.Select(r => r.Record.RawPayload).ToArray(),
            ReceivedAt = rows.Select(r => r.Record.ReceivedAtUtc.ToUniversalTime()).ToArray(),
        });
    }

    public async Task ConfirmTradesAsync(IEnumerable<TickRecord> trades, IEnumerable<RejectedRecord> rejected, CancellationToken ct)
    {
        var receipts = trades.Select(r => (r.ProviderId, r.TradeSequence))
            .Concat(rejected.Select(r => (r.ProviderId, r.TradeSequence))).Where(r => r.TradeSequence.HasValue).ToArray();
        if (receipts.Length == 0) return;

        // Journal replay and direct module calls can precede the first reader after an upgrade.
        foreach (var group in receipts.GroupBy(r => r.ProviderId).OrderBy(g => g.Key, StringComparer.Ordinal))
        {
            var numbers = group.Select(r => r.TradeSequence!.Value).ToArray();
            var args = new { Source = group.Key, First = numbers.Min(), Numbers = numbers };
            await unitOfWork.Connection.ExecuteAsync(Command(
                "SELECT ticks.start_trade_collection(@Source, 'BTC-PERPETUAL', @First)", args, ct));
            const string sql = """
                WITH batch AS (SELECT range_agg(int8range(n,n,'[]')) AS covered FROM unnest(@Numbers) n)
                INSERT INTO provider_checkpoints AS p (provider_id, epoch, seq, collection_start, confirmed_ranges)
                SELECT @Source, 0, ticks.confirmed_prefix(covered, first_seq), first_seq, covered
                FROM trade_collection_starts CROSS JOIN batch WHERE provider_id = @Source
                ON CONFLICT (provider_id) DO UPDATE SET
                    seq = ticks.confirmed_prefix(p.confirmed_ranges + EXCLUDED.confirmed_ranges, p.collection_start),
                    confirmed_ranges = p.confirmed_ranges + EXCLUDED.confirmed_ranges, updated_at = now()
                WHERE NOT (p.confirmed_ranges @> EXCLUDED.confirmed_ranges)
                """;
            await unitOfWork.Connection.ExecuteAsync(Command(sql, args, ct));
        }
    }

    public async Task AdvanceCheckpointAsync(
        IReadOnlyDictionary<string, SequenceCheckpoint> checkpoints, CancellationToken cancellationToken)
    {
        if (checkpoints.Count == 0)
        {
            return;
        }

        await unitOfWork.Connection.ExecuteAsync(Command(UpsertCheckpointsSql, CheckpointParameters(checkpoints), cancellationToken));
    }

    public static DynamicParameters CheckpointParameters(IReadOnlyDictionary<string, SequenceCheckpoint> checkpoints)
    {
        var rows = checkpoints.OrderBy(c => c.Key, StringComparer.Ordinal).ToList();
        return new DynamicParameters(new
        {
            CheckpointProviders = rows.Select(c => c.Key).ToArray(),
            Epochs = rows.Select(c => c.Value.Epoch).ToArray(),
            Seqs = rows.Select(c => c.Value.Seq).ToArray(),
        });
    }

    private CommandDefinition Command(string sql, object parameters, CancellationToken cancellationToken) =>
        new(sql, parameters, unitOfWork.Transaction, cancellationToken: cancellationToken);

    private static RejectedRecord Reject(TickRecord record, string code, string reason) =>
        new(record.ProviderId, record.TradeSequence is not null ? JsonSerializer.Serialize(new
        {
            record.ProviderId, record.TradeId, record.Ticker, record.Price, record.Volume, record.TimestampUtc, record.TradeSequence
        }) : record.Observation is null ? record.MarketPayload() : JsonSerializer.Serialize(record), code, reason, record.ReceivedAtUtc) { TradeSequence = record.TradeSequence };
}
