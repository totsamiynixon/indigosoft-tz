using Aggregator.Modules.Ticks.Contracts.Queries;
using Npgsql;

namespace Aggregator.Api;

internal static class TickEndpoints
{
    public static async Task<IResult> SearchAsync(string? providerId, string? ticker, DateTimeOffset? from, DateTimeOffset? to,
        string? after, int? limit, ITickQueries ticks, CancellationToken cancellationToken)
    {
        var query = new SearchTicksQuery(providerId, from, to, ticker?.Trim().ToUpperInvariant(), after, limit ?? 100);
        try
        {
            return Results.Ok(await ticks.ExecuteAsync(query, cancellationToken));
        }
        catch (ArgumentException) when (after is not null)
        {
            return Results.BadRequest(new { error = "Invalid pagination cursor." });
        }
        catch (Exception ex) when (ex is NpgsqlException or TimeoutException)
        {
            return Results.Problem(statusCode: StatusCodes.Status503ServiceUnavailable, title: "Tick storage unavailable");
        }
    }
}
