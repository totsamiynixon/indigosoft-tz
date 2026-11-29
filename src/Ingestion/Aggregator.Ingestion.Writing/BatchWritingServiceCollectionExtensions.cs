using Aggregator.Core;
using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Writing.Batching;
using Aggregator.Ingestion.Writing.Buffering;
using Aggregator.Ingestion.Writing.Persistence;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Writing;

public static class BatchWritingServiceCollectionExtensions
{
    /// <summary>
    /// Registers the write side (the queue, batching, retry and poison-record isolation, the disk buffer, the batch writer and the
    /// stats logger) with <see cref="WritingOptions"/> bound from <paramref name="section"/>, the "Ingestion:Writing" configuration
    /// section, and validated at startup.
    /// </summary>
    /// <inheritdoc cref="AddBatchWriting(IServiceCollection, Action{WritingOptions})" path="/remarks"/>
    public static IServiceCollection AddBatchWriting(this IServiceCollection services, IConfiguration section)
    {
        services.AddOptions<WritingOptions>().Bind(section);
        return services.AddBatchWritingServices();
    }

    /// <summary>
    /// Registers the write side (the queue, batching, retry and poison-record isolation, the disk buffer, the batch writer and the
    /// stats logger) with <see cref="WritingOptions"/> set by <paramref name="configure"/> and validated at startup.
    /// </summary>
    /// <remarks>
    /// The host provides <c>WriteTickBatch</c>.
    /// <para>
    /// REGISTRATION ORDER MATTERS. Hosted services start in registration order and stop in the REVERSE order. Call this BEFORE
    /// registering the hosted service that runs the provider readers (<c>AddProviderReading</c>): on shutdown the readers then stop first
    /// (they hand their providers over and complete the queue) and the writer stops last, after it has drained what they produced.
    /// Registered the other way round, the readers would still be producing into a queue that the writer has already closed.
    /// </para>
    /// <para>
    /// The host's <c>ShutdownTimeout</c> must cover the providers' hand-over plus <see cref="WritingOptions.DrainTimeout"/>,
    /// or the host gives up on the writer while it is still persisting the rest to the disk buffer.
    /// </para>
    /// </remarks>
    public static IServiceCollection AddBatchWriting(this IServiceCollection services, Action<WritingOptions> configure)
    {
        services.AddOptions<WritingOptions>().Configure(configure);
        return services.AddBatchWritingServices();
    }

    public static IServiceCollection AddStagedBatchJournal(this IServiceCollection services)
    {
        services.TryAddSingleton<IDurableBatchJournal<TickBatch, BatchOutcome>, StagedBatchJournal>();
        services.TryAddSingleton<IDeferredBatchQueue<TickBatch>, StagedDeliveryQueue>();
        services.AddHostedService<StagedDeliveryWorker>();
        return services;
    }

    private static IServiceCollection AddBatchWritingServices(this IServiceCollection services)
    {
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<WritingOptions>, WritingOptionsValidator>());
        services.AddOptions<WritingOptions>().ValidateOnStart();

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IIngestionQueue, IngestionQueue>();
        services.TryAddSingleton<BatchCollector>();
        services.TryAddSingleton<DiskBuffer>();
        services.TryAddSingleton<PoisonIsolator>();
        services.TryAddSingleton<ResilientBatchStore>();
        services.TryAddSingleton<BufferingPolicy>();
        services.TryAddSingleton<IDiskRecovery>(sp => sp.GetRequiredService<BufferingPolicy>());

        // The stats logger first: it then also stops after the writer and keeps reporting while the queue drains.
        services.AddHostedService<StatsLogger>();
        services.AddHostedService<BatchWriter>();
        return services;
    }
}
