namespace Aggregator.Core.Cqrs;

public abstract record QueryBase<TResult> : IQuery<TResult>;
