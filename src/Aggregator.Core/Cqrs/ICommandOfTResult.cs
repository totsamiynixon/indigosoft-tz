using MediatR;

namespace Aggregator.Core.Cqrs;

public interface ICommand<TResult> : ICommand, IRequest<TResult>;
