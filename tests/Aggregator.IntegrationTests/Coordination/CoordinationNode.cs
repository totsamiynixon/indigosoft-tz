using Aggregator.Coordination.Core;
using Aggregator.Coordination.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Aggregator.IntegrationTests.Coordination;

/// <summary>One aggregator instance: a real coordinator against the container database, reached through its own cuttable proxy.</summary>
internal sealed class CoordinationNode : IAsyncDisposable
{
    private readonly CancellationTokenSource _cts = new();
    private readonly ServiceProvider _services;
    private readonly string[] _providers;
    private readonly OwnershipMonitor _monitor;
    private Task? _run;

    private CoordinationNode(string id, string applicationNamePrefix, string[] providers, OwnershipMonitor monitor, TcpProxy proxy, string connectionString)
    {
        Id = id;
        Proxy = proxy;
        _providers = providers;
        _monitor = monitor;
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddPostgresCoordination(options =>
        {
            options.ConnectionString = connectionString;
            options.ApplicationNamePrefix = applicationNamePrefix;
            options.CycleInterval = TimeSpan.FromMilliseconds(200);
            options.StabilizationWindow = TimeSpan.FromSeconds(1);
            options.LockKeepaliveInterval = TimeSpan.FromMilliseconds(500);
        }, common =>
        {
            common.InstanceId = id;
            common.HandoverTimeout = TimeSpan.FromSeconds(5);
        });
        _services = services.BuildServiceProvider();
        Coordinator = _services.GetRequiredService<IOwnershipCoordinator>();
    }

    public string Id { get; }

    public TcpProxy Proxy { get; }

    public IOwnershipCoordinator Coordinator { get; }

    public IReadOnlyCollection<string> Owned => Coordinator.Owned;

    public static CoordinationNode Create(string id, string applicationNamePrefix, string[] providers, OwnershipMonitor monitor, string containerConnectionString)
    {
        var container = new NpgsqlConnectionStringBuilder(containerConnectionString);
        var proxy = new TcpProxy(container.Host!, container.Port);
        var viaProxy = new NpgsqlConnectionStringBuilder(containerConnectionString) { Host = "127.0.0.1", Port = proxy.Port };
        return new CoordinationNode(id, applicationNamePrefix, providers, monitor, proxy, viaProxy.ConnectionString);
    }

    public void Start() => _run = Coordinator.RunAsync(_providers, _monitor.HandlerFor(Id), _cts.Token);

    /// <summary>Stops gracefully: hands every provider over and releases the locks.</summary>
    public async Task StopAsync()
    {
        await _cts.CancelAsync();
        if (_run is not null)
        {
            await _run.WaitAsync(TimeSpan.FromSeconds(30));
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        await _services.DisposeAsync();
        await Proxy.DisposeAsync();
        _cts.Dispose();
    }
}
