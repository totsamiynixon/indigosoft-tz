using Aggregator.Ingestion.Writing.Persistence;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.AtomicBatch.Contracts;
using Aggregator.Modules.Ticks.AtomicBatch;
using Aggregator.Modules.Ticks.Staged.Contracts;
using Aggregator.Modules.Ticks.Staged;
using Aggregator.Modules.Ticks.BatchWithStatus.Contracts;
using Aggregator.Modules.Ticks.BatchWithStatus;

namespace Aggregator;

internal static class TickStorageRegistration
{
    public static void AddTickStorage(this IServiceCollection services, BatchStorageVariant variant, string database)
    {
        switch (variant)
        {
            case BatchStorageVariant.AtomicBatch:
                services.AddAtomicBatchTicks(database);
                services.AddSingleton<WriteTickBatch>(sp =>
                {
                    var module = sp.GetRequiredService<IAtomicBatchTicksModule>();
                    return (batch, ct) => module.ExecuteAsync(new StoreTickBatchCommand(batch), ct);
                });
                break;
            case BatchStorageVariant.BatchWithStatus:
                services.AddBatchWithStatusTicks(database);
                services.AddSingleton<WriteTickBatch>(sp =>
                {
                    var module = sp.GetRequiredService<IBatchWithStatusTicksModule>();
                    return (batch, ct) =>
                    {
                        var results = new List<IngestResult>(batch.Records.Count + batch.Rejected.Count);
                        results.AddRange(batch.Records.Select(r => new IngestedTrade(r)));
                        results.AddRange(batch.Rejected.Select(r => new IngestRejection(r)));
                        return module.ExecuteAsync(new StoreIngestResultsCommand(results, batch.Checkpoints, batch.ValidatedAtUtc), ct);
                    };
                });
                break;
            case BatchStorageVariant.Staged:
                services.AddStagedTicks(database);
                services.AddSingleton<WriteTickBatch>(sp => (batch, ct) => WriteStagedAsync(sp, batch, ct));
                break;
            default:
                throw new InvalidOperationException($"Unknown tick storage variant '{variant}'.");
        }
    }

    private static async Task<BatchOutcome> WriteStagedAsync(IServiceProvider services, TickBatch batch, CancellationToken ct)
    {
        await using var scope = services.CreateAsyncScope();
        var module = scope.ServiceProvider.GetRequiredService<IStagedTicksModule>();
        await module.ExecuteAsync(new StoreTicksCommand(batch), ct);
        await module.ExecuteAsync(new StoreRejectedCommand(batch.CommandId), ct);
        return await module.ExecuteAsync(new AdvanceCheckpointCommand(batch.CommandId), ct);
    }
}
