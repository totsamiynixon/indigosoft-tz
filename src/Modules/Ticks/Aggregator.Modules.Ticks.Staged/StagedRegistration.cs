using Aggregator.Modules.Ticks.Postgres.Storage;
using Aggregator.Modules.Ticks.Postgres;
using Aggregator.Modules.Ticks.Staged.Contracts;
using Microsoft.Extensions.DependencyInjection;

namespace Aggregator.Modules.Ticks.Staged;

public static class StagedRegistration
{
    public static IServiceCollection AddStagedTicks(this IServiceCollection services, string connectionString)
    {
        services.AddTickPostgres(connectionString, "ticks_staged", BatchTables.Separate);
        services.AddScoped<IStagedTicksModule, StagedTicksModule>();
        return services;
    }
}
