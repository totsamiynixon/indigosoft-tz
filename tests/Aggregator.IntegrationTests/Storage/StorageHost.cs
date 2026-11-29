using Aggregator.Ingestion.Writing.Persistence;
using Aggregator.IntegrationTests.Infrastructure;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Aggregator.Modules.Ticks.Contracts;
using Dapper;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Aggregator.IntegrationTests.Storage;

internal sealed class StorageHost : IAsyncDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("ticks-store-").FullName;
    private readonly string _database;
    private readonly string _variant;
    public ServiceProvider Services { get; private set; }
    public string Schema { get; }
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
            ["Ingestion:Writing:DiskBufferDirectory"] = _directory
        }).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddTickAggregation(config);
        return services.BuildServiceProvider();
    }

    public async Task RestartAsync()
    {
        await Services.DisposeAsync();
        Services = Build();
    }

    public Task<BatchOutcome> WriteAsync(TickBatch batch) => Services.GetRequiredService<WriteTickBatch>()(batch, CancellationToken.None);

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

    public async ValueTask DisposeAsync()
    {
        await Services.DisposeAsync();
        Directory.Delete(_directory, true);
    }
}
