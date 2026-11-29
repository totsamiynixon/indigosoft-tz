using Npgsql;
using Respawn;
using Testcontainers.PostgreSql;
using Xunit;

namespace Aggregator.IntegrationTests.Infrastructure;

/// <summary>
/// One PostgreSQL 17 container per test collection; schema comes from the very same db/init/*.sql the compose stack uses.
/// Call <see cref="ResetAsync"/> at the start of each test to wipe the data (Respawn).
/// </summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    private PostgreSqlContainer? _container;
    private readonly string? _admin = Environment.GetEnvironmentVariable("TICKS_TEST_POSTGRES");
    private readonly string _database = $"ticks_test_{Guid.NewGuid():N}";

    private Respawner? _respawner;

    public string ConnectionString => _container?.GetConnectionString() ?? new NpgsqlConnectionStringBuilder(_admin) { Database = _database }.ConnectionString;

    public NpgsqlDataSource CreateDataSource(Action<NpgsqlConnectionStringBuilder>? configure = null)
    {
        var builder = new NpgsqlConnectionStringBuilder(ConnectionString);
        configure?.Invoke(builder);
        return NpgsqlDataSource.Create(builder.ConnectionString);
    }

    public async ValueTask InitializeAsync()
    {
        if (_admin is null)
        {
            _container = new PostgreSqlBuilder("postgres:17-alpine").WithCommand("-c", "max_connections=300").Build();
            await _container.StartAsync();
        }
        else
        {
            await ExecuteAdminAsync($"CREATE DATABASE {_database}");
        }

        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !Directory.Exists(Path.Combine(dir.FullName, "db", "init")))
        {
            dir = dir.Parent;
        }

        if (dir is null)
        {
            throw new InvalidOperationException("db/init not found above " + AppContext.BaseDirectory);
        }

        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();
        foreach (var file in Directory.GetFiles(Path.Combine(dir.FullName, "db", "init"), "*.sql").Order())
        {
            await using var command = new NpgsqlCommand(await File.ReadAllTextAsync(file), connection);
            await command.ExecuteNonQueryAsync();
        }

        _respawner = await Respawner.CreateAsync(connection, new RespawnerOptions
        {
            DbAdapter = DbAdapter.Postgres,
            SchemasToInclude = ["ticks", "ticks_staged", "ticks_results"],
        });
    }

    public async Task ResetAsync()
    {
        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();
        await _respawner!.ResetAsync(connection);
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null) await _container.DisposeAsync();
        else if (_admin is not null) await ExecuteAdminAsync($"DROP DATABASE IF EXISTS {_database} WITH (FORCE)");
    }

    private async Task ExecuteAdminAsync(string sql)
    {
        await using var connection = new NpgsqlConnection(_admin);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}
