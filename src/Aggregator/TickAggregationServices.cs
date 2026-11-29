using Aggregator.Coordination.InProcess;
using Aggregator.Coordination.Postgres;
using Aggregator.Ingestion.Reading;
using Aggregator.Ingestion.Writing;
using Aggregator.Integrations.Alpha;
using Aggregator.Integrations.Deribit;
using Aggregator.Integrations.Gamma;

namespace Aggregator;

internal static class TickAggregationServices
{
    public static void AddTickAggregation(this IServiceCollection services, IConfiguration config)
    {
        var database = config.GetConnectionString("Ticks")
            ?? throw new InvalidOperationException("ConnectionStrings:Ticks is required.");

        var storage = (config.GetSection("Storage").Get<StorageOptions>() ?? new StorageOptions()).Variant;
        services.AddTickStorage(storage, database);

        var coordination = config.GetSection("Coordination");
        var coordinationMode = coordination.GetValue("Mode", CoordinationMode.Single);
        switch (coordinationMode)
        {
            case CoordinationMode.Single:
                services.AddInProcessCoordination(coordination);
                break;
            case CoordinationMode.Postgres:
                services.AddPostgresCoordination(coordination);
                services.PostConfigure<PostgresCoordinationOptions>(options =>
                {
                    if (string.IsNullOrEmpty(options.ConnectionString))
                    {
                        options.ConnectionString = database;
                    }
                });
                break;
            default:
                throw new InvalidOperationException("Unknown coordination mode.");
        }

        services.AddAlphaIntegration().AddDeribitIntegration().AddGammaIntegration();
        // Hosted services stop in reverse order. Readers finish before the writer drains.
        services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromSeconds(90));
        if (storage == BatchStorageVariant.Staged)
            services.AddStagedBatchJournal(); // Start delivery before the writer, stop it after the writer drains.
        services.AddBatchWriting(config.GetSection(WritingOptions.SectionName));
        if (storage != BatchStorageVariant.AtomicBatch)
        {
            services.PostConfigure<WritingOptions>(options =>
                options.DiskBufferDirectory = Path.Combine(options.DiskBufferDirectory,
                    storage == BatchStorageVariant.BatchWithStatus ? "UnifiedResults" : "Staged"));
        }

        if (storage == BatchStorageVariant.Staged)
        {
            if (coordinationMode == CoordinationMode.Postgres)
            {
                services.AddOptions<WritingOptions>().Validate(
                    options => !string.IsNullOrWhiteSpace(options.StagedJournalDirectory),
                    "Staged writers with Postgres coordination must share Ingestion:Writing:StagedJournalDirectory.");
            }
        }

        services.AddProviderReading(config);
    }
}
