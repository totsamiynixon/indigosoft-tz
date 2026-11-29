using AwesomeAssertions;
using Npgsql;
using Xunit;

namespace Aggregator.IntegrationTests.Infrastructure;

[Collection(PostgresCollection.Name)]
public sealed class SmokeTests(PostgresFixture postgres)
{
    [Fact]
    public async Task Schema_is_applied_and_reset_clears_data()
    {
        await postgres.ResetAsync();
        await using var connection = new NpgsqlConnection(postgres.ConnectionString);
        await connection.OpenAsync();

        await using (var insert = new NpgsqlCommand(
            "insert into ticks.provider_checkpoints(provider_id, epoch, seq) values ('p', 1, 1)", connection))
        {
            await insert.ExecuteNonQueryAsync();
        }

        await postgres.ResetAsync();

        await using var count = new NpgsqlCommand("select count(*) from ticks.provider_checkpoints", connection);
        ((long)(await count.ExecuteScalarAsync())!).Should().Be(0);
    }
}
