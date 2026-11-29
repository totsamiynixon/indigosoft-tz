using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Postgres.Storage;
using Aggregator.Modules.Ticks.BatchWithStatus.Contracts;
using Dapper;

namespace Aggregator.Modules.Ticks.BatchWithStatus;

internal sealed class BatchWithStatusTicksModule(BatchTransactions transactions, TimeProvider clock) : IBatchWithStatusTicksModule
{
    // A data-modifying CTE runs even for a batch without checkpoints.
    private const string FinishResultsSql = """
        WITH rejections AS (
            INSERT INTO ingest_results (provider_id, payload_hash, reason_code, reason, raw_payload, received_at, trade_seq)
            SELECT * FROM unnest(@ProviderIds, @PayloadHashes, @ReasonCodes, @Reasons, @Payloads, @ReceivedAt, @RejectionSequences::bigint[])
            ON CONFLICT (provider_id, payload_hash, reason_code) WHERE status = 'rejected' DO NOTHING
        )
        """ + "\n" + BatchWriteSteps.UpsertCheckpointsSql;

    public Task<BatchOutcome> ExecuteAsync(StoreIngestResultsCommand command, CancellationToken cancellationToken = default) =>
        transactions.CommitAsync(async sql =>
        {
            var trades = new List<TickRecord>();
            var rejected = new List<RejectedRecord>();
            foreach (var item in command.Results)
            {
                switch (item)
                {
                    case IngestedTrade trade:
                        trades.Add(trade.Record);
                        break;
                    case IngestRejection rejection:
                        rejected.Add(rejection.Record);
                        break;
                    default:
                        throw new ArgumentException("Unknown ingestion result.", nameof(command));
                }
            }

            var result = await sql.StoreTicksAsync(trades, rejected, command.ValidatedAtUtc ?? clock.GetUtcNow(), cancellationToken);
            if (result.Rejections.Count > 0 || command.Checkpoints.Count > 0)
            {
                var parameters = BatchWriteSteps.RejectionParameters(result.Rejections);
                parameters.AddDynamicParams(BatchWriteSteps.CheckpointParameters(command.Checkpoints));
                await sql.Transaction.Connection!.ExecuteAsync(new CommandDefinition(
                    FinishResultsSql, parameters, sql.Transaction, cancellationToken: cancellationToken));
            }
            await sql.ConfirmTradesAsync(trades, rejected, cancellationToken);
            return result.Outcome;
        }, cancellationToken);
}
