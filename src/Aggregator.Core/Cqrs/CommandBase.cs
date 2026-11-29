namespace Aggregator.Core.Cqrs;

public abstract record CommandBase<TResult> : ICommand<TResult>
{
    public Guid CommandId { get; init; } = Guid.NewGuid();
}
