namespace Aggregator.Modules.Ticks.Contracts.Recovery;

public interface ITradeRecoveryCommands
{
    Task ExecuteAsync(StartTradeCollectionCommand command, CancellationToken ct);
    Task<TradeGapAttempt?> ExecuteAsync(ClaimTradeGapCommand command, CancellationToken ct);
    Task ExecuteAsync(FinishTradeGapCommand command, CancellationToken ct);
}
