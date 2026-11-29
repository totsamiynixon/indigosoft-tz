using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text.Json;
using Aggregator.IntegrationTests.Infrastructure;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Aggregator.IntegrationTests.Exchanges;

internal sealed class ScriptedExchange : IAsyncDisposable
{
    private readonly WebApplication _server;
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("ticks-wire-");
    private IHost? _consumer;
    private readonly bool _hasHistory;
    private readonly Action<IServiceCollection>? _register;
    private int _sessions;
    private bool _started;
    public ConcurrentQueue<JsonElement> Subscriptions { get; } = new();
    public ITickQueries Queries => _consumer!.Services.GetRequiredService<ITickQueries>();

    public ScriptedExchange(Func<WebSocket, int, CancellationToken, Task> send,
        Action<WebApplication>? mapHistory = null, Action<IServiceCollection>? register = null)
    {
        var builder = WebApplication.CreateBuilder(["--urls=http://127.0.0.1:0"]);
        builder.Logging.ClearProviders();
        _server = builder.Build();
        _server.UseWebSockets();
        _hasHistory = mapHistory is not null;
        _register = register;
        mapHistory?.Invoke(_server);
        _server.Map("/feed", async context =>
        {
            using var socket = await context.WebSockets.AcceptWebSocketAsync();
            var ct = context.RequestAborted;
            var buffer = new byte[2048];
            using var payload = new MemoryStream();
            WebSocketReceiveResult message;
            do
            {
                message = await socket.ReceiveAsync(new ArraySegment<byte>(buffer), ct);
                if (message.MessageType == WebSocketMessageType.Close) return;
                payload.Write(buffer, 0, message.Count);
            } while (!message.EndOfMessage);
            using var doc = JsonDocument.Parse(payload.ToArray());
            Subscriptions.Enqueue(doc.RootElement.Clone());
            await send(socket, Interlocked.Increment(ref _sessions), ct);
            if (socket.State == WebSocketState.Open)
            {
                await socket.ReceiveAsync(new ArraySegment<byte>(buffer), ct);
                if (socket.State == WebSocketState.CloseReceived)
                    await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "done", ct);
            }
        });
    }

    public async Task StartAsync(PostgresFixture postgres, string type, string source, params string[] symbols)
    {
        await _server.StartAsync();
        var url = new Uri(_server.Urls.Single());
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Logging.ClearProviders();
        var settings = new Dictionary<string, string?> {
            ["ConnectionStrings:Ticks"] = postgres.ConnectionString, ["Providers:0:Id"] = source, ["Providers:0:Type"] = type,
            ["Providers:0:WebSocketUrl"] = new UriBuilder(url) { Scheme = "ws", Path = "/feed" }.Uri.ToString(),
            ["Providers:0:IdleTimeout"] = "00:01:00", ["Ingestion:Writing:DiskBufferDirectory"] = _directory.FullName,
            ["Ingestion:Writing:MaxBatchDelay"] = "00:00:00.300", ["Ingestion:Reading:HistoryPollInterval"] = "00:00:00.100",
            ["Ingestion:Reading:ReconnectBaseDelay"] = "00:00:00.010"
        };
        if (_hasHistory) settings["Providers:0:RestUrl"] = url.ToString();
        for (var i = 0; i < symbols.Length; i++) settings[$"Providers:0:Instruments:{i}"] = symbols[i];
        builder.Configuration.AddInMemoryCollection(settings);
        builder.Services.AddTickAggregation(builder.Configuration);
        _register?.Invoke(builder.Services);
        _consumer = builder.Build();
        await _consumer.StartAsync();
        _started = true;
    }

    public static Task SendAsync(WebSocket socket, object message, CancellationToken ct) =>
        socket.SendAsync(new ArraySegment<byte>(JsonSerializer.SerializeToUtf8Bytes(message)), WebSocketMessageType.Text, true, ct);

    public async ValueTask DisposeAsync()
    {
        if (_consumer is not null)
        {
            if (_started) await _consumer.StopAsync();
            _consumer.Dispose();
        }
        await _server.StopAsync();
        await _server.DisposeAsync();
        _directory.Delete(true);
    }
}
