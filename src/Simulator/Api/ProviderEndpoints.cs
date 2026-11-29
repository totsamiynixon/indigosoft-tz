using Microsoft.Extensions.Options;
using Simulator.Protocols;
using Simulator.Storage;
using Simulator.Streaming;

namespace Simulator.Api;

internal static class ProviderEndpoints
{
    public static void MapProvider(this IEndpointRouteBuilder app)
    {
        var protocol = app.ServiceProvider.GetRequiredService<IProviderProtocol>();
        app.ServiceProvider.GetRequiredService<SimulatorExchange>().MapHistory(app, protocol);
        app.MapGet(protocol.WebSocketPath, (HttpContext context, ConnectionHandler handler) => handler.HandleAsync(context));
        app.MapGet("/sent", (SentLedger ledger) =>
        {
            var tradeIds = ledger.TradeIds();
            return Results.Ok(new { count = tradeIds.Length, tradeIds });
        });
        app.MapGet("/health", (IOptions<SimulatorOptions> settings) => Results.Ok(new { status = "ok", provider = settings.Value.Provider.ResolvedId }));
    }
}
