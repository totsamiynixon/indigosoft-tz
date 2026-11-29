using Aggregator.Modules.Ticks.Contracts.Queries;
using MediatR;
using Microsoft.Extensions.DependencyInjection;

namespace Aggregator.Modules.Ticks.Postgres.Queries;

internal sealed class TickQueries(IServiceScopeFactory scopes) : ITickQueries
{
    public async Task<TResult> ExecuteAsync<TResult>(TickQuery<TResult> query, CancellationToken cancellationToken = default)
    {
        await using var scope = scopes.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<ISender>().Send(query, cancellationToken);
    }
}
