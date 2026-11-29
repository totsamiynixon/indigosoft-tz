namespace Aggregator.Modules.Ticks.Contracts.Recovery;

public interface IBinanceRecoveryStore
{
    Task<BinanceRecoveryRange?> OpenAsync(string source, string instrument, long? fromId, long? untilId, Guid generation, CancellationToken ct);
    Task<bool> PageStoredAsync(string source, IReadOnlyList<TickRecord> records, IReadOnlyList<RejectedRecord> rejected, CancellationToken ct);
    Task<bool> ConfirmAsync(string source, string instrument, Guid generation, long lastId, bool finished, CancellationToken ct);
}
