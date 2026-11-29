using Aggregator.Core.Cqrs;

namespace Aggregator.Modules.Ticks.Staged.Contracts;

public sealed record StoreRejectedCommand(Guid BatchId) : ICommand;
