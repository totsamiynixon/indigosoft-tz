using Aggregator.Ingestion.Writing.Persistence;
using Aggregator.Core;
using Aggregator.IntegrationTests.Infrastructure;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Aggregator.Modules.Ticks.Contracts;
using Dapper;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Aggregator.IntegrationTests.Storage;

internal sealed class StorageHost : IAsyncDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("ticks-store-").FullName;
    private readonly string _database;
    private readonly string _variant;
    private readonly SemaphoreSlim _finish = new(1);
    private IHostedService[] _writers = [];
    public ServiceProvider Services { get; private set; }
    public string Schema { get; }
    public string DeliveryDirectory => Path.Combine(_directory, "Staged", "in-flight", "delivery");
    public ITickQueries Queries => Services.GetRequiredService<ITickQueries>();
    public ITradeRecoveryCommands Recovery => Services.GetRequiredService<ITradeRecoveryCommands>();

    public StorageHost(PostgresFixture postgres, string variant)
    {
        _database = postgres.ConnectionString;
        _variant = variant;
        Schema = variant switch {
            "AtomicBatch" => "ticks", "BatchWithStatus" => "ticks_results", "Staged" => "ticks_staged",
            _ => throw new ArgumentOutOfRangeException(nameof(variant))
        };
        Services = Build();
    }

    private ServiceProvider Build()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> {
            ["ConnectionStrings:Ticks"] = _database, ["Storage:Variant"] = _variant,
            ["Ingestion:Writing:DiskBufferDirectory"] = _directory,
            ["Ingestion:Writing:DrainTimeout"] = "00:00:01",
            ["Ingestion:Writing:WriteRetryMaxDelay"] = "00:00:01"
        }).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IConfiguration>(config);
        services.AddTickAggregation(config);
        foreach (var other in services.Where(s => s.ServiceType == typeof(IHostedService)
                     && s.ImplementationType?.Assembly != typeof(WriteTickBatch).Assembly).ToList())
            services.Remove(other);
        return services.BuildServiceProvider();
    }

    public async Task RestartAsync()
    {
        await StopWritersAsync();
        await Services.DisposeAsync();
        Services = Build();
    }

    public async Task StartWritersAsync()
    {
        _writers = Services.GetServices<IHostedService>().ToArray();
        foreach (var service in _writers) await service.StartAsync(CancellationToken.None);
    }

    private async Task StopWritersAsync()
    {
        foreach (var service in _writers.Reverse()) await service.StopAsync(CancellationToken.None);
        _writers = [];
    }

    public Task<BatchOutcome> AdmitAsync(TickBatch batch) => Services.GetRequiredService<WriteTickBatch>()(batch, CancellationToken.None);

    public async Task<BatchOutcome> WriteAsync(TickBatch batch)
    {
        var outcome = await AdmitAsync(batch);
        if (_variant == "Staged") await DrainAsync();
        return outcome;
    }

    public async Task DrainAsync()
    {
        await _finish.WaitAsync();
        try
        {
            var queue = Services.GetRequiredService<IDeferredBatchQueue<TickBatch>>();
            var finish = Services.GetRequiredService<FinishTickBatch>();
            while (await queue.PeekAsync(CancellationToken.None) is { } next)
                await finish(next.Batch.CommandId, CancellationToken.None);
        }
        finally { _finish.Release(); }
    }

    public async Task SqlAsync(string sql)
    {
        await using var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(_database) { SearchPath = Schema }.ConnectionString);
        await connection.ExecuteAsync(sql);
    }

    public async Task<long> CountAsync(string table)
    {
        await using var connection = new NpgsqlConnection(_database);
        return await connection.ExecuteScalarAsync<long>($"SELECT count(*) FROM {Schema}.{table}");
    }

    public async Task<long> NextTicketAsync()
    {
        await using var connection = new NpgsqlConnection(_database);
        return await connection.ExecuteScalarAsync<long>("SELECT last_value + 1 FROM ticks_staged.pending_stream_batches_ticket_seq");
    }

    public async ValueTask DisposeAsync()
    {
        await StopWritersAsync();
        await Services.DisposeAsync();
        _finish.Dispose();
        Directory.Delete(_directory, true);
    }
}
