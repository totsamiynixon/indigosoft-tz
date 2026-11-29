using Aggregator.Core.Cqrs;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Aggregator.Modules.Ticks.Postgres.Queries;
using Aggregator.Modules.Ticks.Postgres.Storage;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Aggregator.Modules.Ticks.Postgres;

public static class TicksServiceCollectionExtensions
{
    public static IServiceCollection AddTickPostgres(this IServiceCollection services, string connectionString,
        string schema, BatchTables tables)
    {
        services.AddMediatR(config =>
        {
            config.RegisterServicesFromAssemblyContaining<GetCheckpointsHandler>();
            config.AddAggregatorBehaviors(transactional: false);
        });

        var builder = new NpgsqlConnectionStringBuilder(connectionString) { SearchPath = schema };
        services.AddSingleton(_ => NpgsqlDataSource.Create(builder.ConnectionString));
        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton(tables);
        services.AddScoped<NpgsqlUnitOfWork>();
        services.AddScoped<BatchWriteSteps>();
        services.AddSingleton<BatchTransactions>();
        services.AddSingleton<IBinanceRecoveryStore, BinanceRecoveryStore>();
        services.AddSingleton<ITradeRecoveryCommands, TradeRecoveryCommands>();
        services.AddSingleton<ITickQueries, TickQueries>();
        return services;
    }
}
