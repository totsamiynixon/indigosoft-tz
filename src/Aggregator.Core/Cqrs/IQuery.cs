using MediatR;

namespace Aggregator.Core.Cqrs;

public interface IQuery<TResult> : IRequest<TResult>;
