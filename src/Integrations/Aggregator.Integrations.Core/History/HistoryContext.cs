using Aggregator.Integrations.Core.Messages;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Contracts.Queries;

namespace Aggregator.Integrations.Core.History;

/// <summary>Both admission paths use the same queue. WS trades have already been counted at decode time. ObservationTail
/// includes pending observations for anonymous streams and is available after the disk buffer has drained.</summary>
public sealed record HistoryContext(
    ITickQueries Ticks,
    TimeProvider Time,
    TimeSpan FallbackDelay,
    TimeSpan PollInterval,
    Func<int, TimeSpan> RestoreRetryDelay,
    Func<ParsedItem, CancellationToken, ValueTask> AcceptLiveAsync,
    Func<ParsedItem, CancellationToken, ValueTask> AcceptRecoveredAsync,
    Func<string, TradeFields[]>? ObservationTail);
