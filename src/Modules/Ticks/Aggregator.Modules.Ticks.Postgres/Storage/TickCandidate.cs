using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Modules.Ticks.Postgres.Storage;

internal readonly record struct TickCandidate(TickRecord Record, long ContentHash);
