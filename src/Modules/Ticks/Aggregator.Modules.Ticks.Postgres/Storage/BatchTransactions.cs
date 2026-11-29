using Microsoft.Extensions.DependencyInjection;

namespace Aggregator.Modules.Ticks.Postgres.Storage;

/// <summary>Each invocation owns one SQL transaction, including when modules are used concurrently.</summary>
public sealed class BatchTransactions(IServiceScopeFactory scopes)
{
    public async Task<T> CommitAsync<T>(Func<BatchWriteSteps, Task<T>> write, CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var work = scope.ServiceProvider.GetRequiredService<NpgsqlUnitOfWork>();
        var steps = scope.ServiceProvider.GetRequiredService<BatchWriteSteps>();
        await work.BeginAsync(cancellationToken);
        try
        {
            var result = await write(steps);
            await work.CommitAsync(cancellationToken);
            return result;
        }
        catch
        {
            await work.RollbackAsync(CancellationToken.None);
            throw;
        }
    }
}
