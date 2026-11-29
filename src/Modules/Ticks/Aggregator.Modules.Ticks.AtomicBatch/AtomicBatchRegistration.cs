using Aggregator.Modules.Ticks.Postgres.Storage;
using Aggregator.Modules.Ticks.Postgres;
using Aggregator.Modules.Ticks.AtomicBatch.Contracts;
using Microsoft.Extensions.DependencyInjection;

namespace Aggregator.Modules.Ticks.AtomicBatch;

public static class AtomicBatchRegistration
{
    public static IServiceCollection AddAtomicBatchTicks(this IServiceCollection services, string connectionString)
    {
        services.AddTickPostgres(connectionString, "ticks", BatchTables.Separate);
        services.AddSingleton<IAtomicBatchTicksModule, AtomicBatchTicksModule>();
        return services;
    }
}
