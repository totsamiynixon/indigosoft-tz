using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Reading;

/// <summary>Fails the host at startup, with every problem listed, on reconnect or buffer settings the readers cannot work with.</summary>
internal sealed class ReadingOptionsValidator : IValidateOptions<ReadingOptions>
{
    public ValidateOptionsResult Validate(string? name, ReadingOptions options)
    {
        var errors = new List<string>();

        if (options.ReconnectBaseDelay <= TimeSpan.Zero)
        {
            errors.Add($"{ReadingOptions.SectionName}:{nameof(options.ReconnectBaseDelay)} must be positive.");
        }

        if (options.ReconnectMaxDelay < options.ReconnectBaseDelay)
        {
            errors.Add($"{ReadingOptions.SectionName}:{nameof(options.ReconnectMaxDelay)} must not be shorter than {nameof(options.ReconnectBaseDelay)}.");
        }

        if (options.StableConnectionThreshold <= TimeSpan.Zero)
        {
            errors.Add($"{ReadingOptions.SectionName}:{nameof(options.StableConnectionThreshold)} must be positive.");
        }

        if (options.HistoryFallbackDelay <= TimeSpan.Zero || options.HistoryPollInterval <= TimeSpan.Zero)
            errors.Add("History fallback delay and poll interval must be positive.");

        if (options.BackfillLiveBufferCapacity < 1)
        {
            errors.Add($"{ReadingOptions.SectionName}:{nameof(options.BackfillLiveBufferCapacity)} must be at least 1.");
        }

        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }
}
