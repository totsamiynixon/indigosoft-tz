using MediatR;
using Microsoft.Extensions.DependencyInjection;

namespace Aggregator.Core.Cqrs;

/// <summary>Wraps commands (not queries) in the module's transaction. Resolves <see cref="IUnitOfWork"/> lazily.</summary>
public sealed class UnitOfWorkBehavior<TRequest, TResponse>(IServiceProvider services) : IPipelineBehavior<TRequest, TResponse>
    where TRequest : notnull
{
    public async Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken cancellationToken)
    {
        if (request is not ICommand)
        {
            return await next(cancellationToken);
        }

        var uow = services.GetRequiredService<IUnitOfWork>();
        await uow.BeginAsync(cancellationToken);
        try
        {
            var response = await next(cancellationToken);
            await uow.CommitAsync(cancellationToken);
            return response;
        }
        catch
        {
            await uow.RollbackAsync(CancellationToken.None);
            throw;
        }
    }
}
