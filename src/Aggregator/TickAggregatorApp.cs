using Aggregator.Api;

namespace Aggregator;

internal static class TickAggregatorApp
{
    public static WebApplication Build(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);
        builder.Services.AddTickAggregation(builder.Configuration);
        var app = builder.Build();
        app.MapGet("/", () => Results.Redirect($"http://127.0.0.1:{Environment.GetEnvironmentVariable("INDIGO_LAB_PORT") ?? "8176"}/"));
        app.MapGet("/tests/Aggregator.IntegrationTests/Exchanges/BinanceCrashRecoveryTests.cs",
            () => LabFile("binance-test.txt", "text/plain; charset=utf-8"));
        app.MapGet("/health", () => Results.Ok(new { status = "ok" }));
        app.MapGet("/ready", TickEndpoints.ReadyAsync);
        app.MapGet("/ticks", TickEndpoints.SearchAsync);
        return app;
    }

    private static IResult LabFile(string resource, string contentType) =>
        Results.Stream(typeof(TickAggregatorApp).Assembly.GetManifestResourceStream(resource)!, contentType);
}
