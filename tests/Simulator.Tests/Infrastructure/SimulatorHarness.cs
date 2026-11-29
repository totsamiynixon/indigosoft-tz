using System.Net.WebSockets;
using System.Text;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Simulator.Tests.Infrastructure;

internal sealed class SimulatorHarness : IAsyncDisposable
{
    private readonly WebApplicationFactory<Program> _factory;
    private readonly HttpClient _http;
    private readonly string _type;
    private readonly string _stateDirectory = Path.Combine(Path.GetTempPath(), "simulator-tests", Guid.NewGuid().ToString("N"));

    public SimulatorHarness(string type, params (string Key, string Value)[] settings)
    {
        _type = type;
        var configuration = new Dictionary<string, string?>
        {
            ["Provider:Type"] = type,
            ["StateDirectory"] = _stateDirectory,
            ["Seed"] = "42",
            ["Rate"] = "300",
            ["SlowClientBufferLimit"] = "5000",
            ["GenerationTick"] = "01:00:00",
        };
        foreach (var (key, value) in settings)
        {
            configuration[key] = value;
        }

        _factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
        {
            builder.ConfigureAppConfiguration((_, config) => config.AddInMemoryCollection(configuration));
            builder.ConfigureTestServices(services =>
            {
                services.AddSingleton<TimeProvider>(Time);
                services.AddLogging(logging => logging.ClearProviders());
            });
        });
        _http = _factory.CreateClient();
    }

    public FakeTimeProvider Time { get; } = new(new DateTimeOffset(2026, 11, 27, 10, 0, 0, TimeSpan.Zero));

    public HttpClient Http => _http;

    public Task<HttpResponseMessage> PostAsync(string path, string json = "{}") =>
        _http.PostAsync(path, new StringContent(json, Encoding.UTF8, "application/json"));

    private string WebSocketPath => _type switch
    {
        "alpha" => "/ws",
        "deribit" => "/ws/api/v2",
        "gamma" => "/",
        _ => throw new ArgumentOutOfRangeException(nameof(_type)),
    };

    public Task<WebSocket> ConnectAsync() =>
        _factory.Server.CreateWebSocketClient().ConnectAsync(new Uri($"ws://localhost{WebSocketPath}"), CancellationToken.None);

    public Task<HttpResponseMessage> HandshakeAsync() => _http.GetAsync(WebSocketPath);

    public async ValueTask DisposeAsync()
    {
        _http.Dispose();
        await _factory.DisposeAsync();
        if (Directory.Exists(_stateDirectory))
        {
            Directory.Delete(_stateDirectory, recursive: true);
        }
    }
}
