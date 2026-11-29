namespace Aggregator.Integrations.Deribit.History;

internal sealed class DeribitHistoryOptions
{
    public TimeSpan DeribitEmptyGapLifetime { get; set; } = TimeSpan.FromHours(24);
    public TimeSpan DeribitMaxGapBackoff { get; set; } = TimeSpan.FromMinutes(15);
    public TimeSpan HistoryPollInterval { get; set; } = TimeSpan.FromSeconds(3);
}
