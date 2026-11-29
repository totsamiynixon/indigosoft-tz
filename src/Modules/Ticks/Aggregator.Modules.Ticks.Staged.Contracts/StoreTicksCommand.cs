using Aggregator.Core.Cqrs;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Modules.Ticks.Staged.Contracts;

public sealed record StoreTicksCommand(TickBatch Batch) : ICommand<BatchOutcome>;
