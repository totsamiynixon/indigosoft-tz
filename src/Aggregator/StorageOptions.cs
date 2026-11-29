namespace Aggregator;

internal sealed class StorageOptions
{
    public BatchStorageVariant Variant { get; set; } = BatchStorageVariant.AtomicBatch;
}
