using Aggregator.Api;

namespace Aggregator;

internal static class TickAggregatorApp
{
    public static WebApplication Build(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);
        builder.Services.AddTickAggregation(builder.Configuration);
        var app = builder.Build();
        app.MapGet("/health", () => Results.Ok(new { status = "ok" }));
        app.MapGet("/ticks", TickEndpoints.SearchAsync);
        return app;
    }
}
