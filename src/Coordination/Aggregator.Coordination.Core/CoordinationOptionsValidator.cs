using Microsoft.Extensions.Options;

namespace Aggregator.Coordination.Core;

/// <summary>Fails the host start with a clear message instead of a coordinator that misbehaves later.</summary>
internal sealed class CoordinationOptionsValidator : IValidateOptions<CoordinationOptions>
{
    public ValidateOptionsResult Validate(string? name, CoordinationOptions options)
    {
        var errors = new List<string>();

        if (string.IsNullOrWhiteSpace(options.InstanceId))
        {
            errors.Add("Coordination:InstanceId must not be empty.");
        }

        if (options.HandoverTimeout <= TimeSpan.Zero)
        {
            errors.Add("Coordination:HandoverTimeout must be positive.");
        }

        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }
}
