using Aggregator.Core.Cqrs;

namespace Aggregator.Modules.Ticks.Contracts.Queries;

public abstract record TickQuery<TResult> : QueryBase<TResult>;
