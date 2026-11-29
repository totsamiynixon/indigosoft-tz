namespace Aggregator.Core.Cqrs;

/// <summary>
/// Transaction boundary of a module.
/// Handlers never commit themselves; <see cref="UnitOfWorkBehavior{TRequest,TResponse}"/> does.
/// </summary>
public interface IUnitOfWork
{
    Task BeginAsync(CancellationToken cancellationToken);
    Task CommitAsync(CancellationToken cancellationToken);
    Task RollbackAsync(CancellationToken cancellationToken);
}
