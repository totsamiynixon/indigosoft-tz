using Aggregator.Core.Cqrs;
using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Modules.Ticks.AtomicBatch.Contracts;

public sealed record StoreTickBatchCommand(TickBatch Batch) : ICommand<BatchOutcome>;
