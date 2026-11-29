namespace Aggregator.Modules.Ticks.Contracts.Queries;

/// <summary>Queries published by the Ticks module.</summary>
public interface ITickQueries
{
    Task<TResult> ExecuteAsync<TResult>(TickQuery<TResult> query, CancellationToken cancellationToken = default);
}
