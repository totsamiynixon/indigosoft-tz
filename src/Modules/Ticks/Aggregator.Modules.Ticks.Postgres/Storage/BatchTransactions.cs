using Aggregator.Core;
using Microsoft.Extensions.DependencyInjection;

namespace Aggregator.Modules.Ticks.Postgres.Storage;

/// <summary>Each invocation owns one SQL transaction, including when modules are used concurrently.</summary>
public sealed class BatchTransactions(IServiceScopeFactory scopes, TimeProvider clock)
{
    public async Task<T> CommitAsync<T>(Func<BatchWriteSteps, Task<T>> write, CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var work = scope.ServiceProvider.GetRequiredService<NpgsqlUnitOfWork>();
        var steps = scope.ServiceProvider.GetRequiredService<BatchWriteSteps>();
        await work.BeginAsync(cancellationToken);
        T result;
        try
        {
            result = await write(steps);
            await work.CommitAsync(cancellationToken);
        }
        catch
        {
            await work.RollbackAsync(CancellationToken.None);
            throw;
        }
        if (AggregatorTelemetry.ReceiveToCommitMs.Enabled && steps.InsertedTrades is { Count: > 0 } trades)
        {
            var committedAt = clock.GetUtcNow();
            foreach (var trade in trades)
                AggregatorTelemetry.ReceiveToCommitMs.Record(Math.Max(0, (committedAt - trade.ReceivedAtUtc).TotalMilliseconds),
                    new KeyValuePair<string, object?>("provider", trade.ProviderId));
        }
        return result;
    }
}
