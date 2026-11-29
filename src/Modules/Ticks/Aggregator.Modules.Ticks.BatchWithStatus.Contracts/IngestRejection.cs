using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Modules.Ticks.BatchWithStatus.Contracts;

public sealed record IngestRejection(RejectedRecord Record) : IngestResult;
