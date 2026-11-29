using Simulator.Api;

namespace Simulator;

/// <summary>
/// The composition root of the simulator. Public so that a host (a test rig, an in-process end-to-end run) can start the
/// same application <c>Program</c> starts: <c>SimulatorApp.Build(["--Provider:Type=deribit", "--urls=http://127.0.0.1:0"])</c>.
/// </summary>
public static class SimulatorApp
{
    /// <summary>
    /// How often Kestrel pings an idle client at the WebSocket level (the client's library answers with a pong);
    /// separate from the application-level ping/heartbeat of the providers' own protocols.
    /// </summary>
    private static readonly TimeSpan WebSocketKeepAlive = TimeSpan.FromSeconds(15);

    /// <summary>Builds the application from command-line arguments and environment variables.</summary>
    public static WebApplication Build(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);

        builder.Logging.AddFilter("Microsoft.AspNetCore", LogLevel.Warning);
        builder.Services.AddSimulator(builder.Configuration);

        var app = builder.Build();
        app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = WebSocketKeepAlive });
        app.MapProvider();
        app.MapFaults();
        return app;
    }
}
