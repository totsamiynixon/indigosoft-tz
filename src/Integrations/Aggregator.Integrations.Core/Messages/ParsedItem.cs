using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Core.Messages;

/// <summary>One item of a message: exactly one of Record / Rejection is set. Epoch/Seq are null for providers without sequence.</summary>
public sealed record ParsedItem(long? Epoch, long? Seq, TickRecord? Record, RejectedRecord? Rejection, AnonymousTrades? Anonymous = null);
