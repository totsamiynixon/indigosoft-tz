namespace Aggregator.Modules.Ticks.Staged;

internal sealed record PendingReceipt(byte[] Receipt, bool Stored, bool Oldest);
