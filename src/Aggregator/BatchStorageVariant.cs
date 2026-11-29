namespace Aggregator;

internal enum BatchStorageVariant
{
    AtomicBatch,
    BatchWithStatus,
    Staged,
    // Existing deployments may still use these configuration values.
    SeparateTables = AtomicBatch,
    UnifiedResults = BatchWithStatus,
}
