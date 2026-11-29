namespace Aggregator.Modules.Ticks.Postgres.Storage;

public sealed class BatchTables
{
    public static BatchTables Separate { get; } = new("ticks", "(provider_id, trade_id)");
    public static BatchTables Unified { get; } = new("ingest_results", "(provider_id, trade_id) WHERE status = 'valid'");

    private BatchTables(string valid, string validKey) => (Valid, ValidKey) = (valid, validKey);

    internal string Valid { get; }
    internal string ValidKey { get; }
}
