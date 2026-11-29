namespace Aggregator.Modules.Ticks.Staged;

internal sealed record AdmissionReceipt(long Ticket, byte[]? Receipt);
