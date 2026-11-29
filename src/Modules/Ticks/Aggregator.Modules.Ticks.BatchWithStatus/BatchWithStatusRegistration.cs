using Aggregator.Modules.Ticks.Postgres.Storage;
using Aggregator.Modules.Ticks.Postgres;
using Aggregator.Modules.Ticks.BatchWithStatus.Contracts;
using Microsoft.Extensions.DependencyInjection;

namespace Aggregator.Modules.Ticks.BatchWithStatus;

public static class BatchWithStatusRegistration
{
    public static IServiceCollection AddBatchWithStatusTicks(this IServiceCollection services, string connectionString)
    {
        services.AddTickPostgres(connectionString, "ticks_results", BatchTables.Unified);
        services.AddSingleton<IBatchWithStatusTicksModule, BatchWithStatusTicksModule>();
        return services;
    }
}
