namespace Aggregator.Modules.Ticks.Contracts.Queries;

public sealed record TickPage(IReadOnlyList<TickDto> Items, string? NextCursor);
