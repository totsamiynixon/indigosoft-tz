using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Writing;

/// <summary>Fails the host at startup, with a clear message, on write-side settings the writer cannot work with.</summary>
internal sealed class WritingOptionsValidator : IValidateOptions<WritingOptions>
{
    public ValidateOptionsResult Validate(string? name, WritingOptions options)
    {
        var errors = new List<string>();

        RequirePositive(errors, options.QueueCapacity, nameof(options.QueueCapacity));
        RequirePositive(errors, options.MaxBatchSize, nameof(options.MaxBatchSize));
        RequirePositive(errors, options.MaxBatchDelay, nameof(options.MaxBatchDelay));
        RequirePositive(errors, options.DrainTimeout, nameof(options.DrainTimeout));
        RequirePositive(errors, options.WriteRetryBaseDelay, nameof(options.WriteRetryBaseDelay));
        RequirePositive(errors, options.WriteAttemptTimeout, nameof(options.WriteAttemptTimeout));
        RequirePositive(errors, options.DiskBufferMaxBytes, nameof(options.DiskBufferMaxBytes));
        RequirePositive(errors, options.DiskBufferSegmentBytes, nameof(options.DiskBufferSegmentBytes));

        if (options.WriteRetryMaxDelay < options.WriteRetryBaseDelay)
        {
            errors.Add($"{Key(nameof(options.WriteRetryMaxDelay))} must not be less than {nameof(options.WriteRetryBaseDelay)}.");
        }

        if (options.DiskBufferAfter < TimeSpan.Zero)
        {
            errors.Add($"{Key(nameof(options.DiskBufferAfter))} must not be negative.");
        }

        if (string.IsNullOrWhiteSpace(options.DiskBufferDirectory))
        {
            errors.Add($"{Key(nameof(options.DiskBufferDirectory))} must not be empty.");
        }

        if (options.StagedJournalDirectory is { } journal && !string.IsNullOrWhiteSpace(options.DiskBufferDirectory))
        {
            if (string.IsNullOrWhiteSpace(journal) || string.Equals(
                Path.TrimEndingDirectorySeparator(Path.GetFullPath(journal)),
                Path.TrimEndingDirectorySeparator(Path.GetFullPath(options.DiskBufferDirectory)),
                OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal))
            {
                errors.Add($"{Key(nameof(options.StagedJournalDirectory))} must name a separate journal directory.");
            }
        }

        if (options.DiskBufferSegmentBytes > options.DiskBufferMaxBytes)
        {
            errors.Add($"{Key(nameof(options.DiskBufferSegmentBytes))} must not exceed {nameof(options.DiskBufferMaxBytes)}.");
        }

        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }

    private static string Key(string option) => $"{WritingOptions.SectionName}:{option}";

    private static void RequirePositive(List<string> errors, long value, string option)
    {
        if (value <= 0)
        {
            errors.Add($"{Key(option)} must be positive.");
        }
    }

    private static void RequirePositive(List<string> errors, TimeSpan value, string option)
    {
        if (value <= TimeSpan.Zero)
        {
            errors.Add($"{Key(option)} must be positive.");
        }
    }
}
