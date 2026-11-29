using System.Text;
using Aggregator.Coordination.Core;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Aggregator.Coordination.Postgres;

/// <summary>Fails the host start with a clear message instead of a coordinator that misbehaves later.</summary>
internal sealed class PostgresCoordinationOptionsValidator(IOptions<CoordinationOptions> common) : IValidateOptions<PostgresCoordinationOptions>
{
    /// <summary>PostgreSQL truncates application_name to NAMEDATALEN - 1 bytes; two long instance ids could then collapse into one "instance".</summary>
    private const int MaxApplicationNameBytes = 63;

    public ValidateOptionsResult Validate(string? name, PostgresCoordinationOptions options)
    {
        var errors = new List<string>();

        if (string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            errors.Add("Coordination:ConnectionString is required.");
        }
        else if (!IsValidConnectionString(options.ConnectionString))
        {
            errors.Add("Coordination:ConnectionString is not a valid PostgreSQL connection string.");
        }

        RequirePositive(errors, options.CycleInterval, nameof(options.CycleInterval));
        RequirePositive(errors, options.LockKeepaliveInterval, nameof(options.LockKeepaliveInterval));
        if (options.StabilizationWindow < TimeSpan.Zero)
        {
            errors.Add("Coordination:StabilizationWindow must not be negative.");
        }

        if (string.IsNullOrWhiteSpace(options.ApplicationNamePrefix))
        {
            errors.Add("Coordination:ApplicationNamePrefix must not be empty.");
        }
        else if (Encoding.UTF8.GetByteCount(options.ApplicationNamePrefix + common.Value.InstanceId) > MaxApplicationNameBytes)
        {
            errors.Add($"Coordination:ApplicationNamePrefix + InstanceId must fit into {MaxApplicationNameBytes} bytes (the PostgreSQL application_name limit).");
        }

        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }

    private static void RequirePositive(List<string> errors, TimeSpan value, string option)
    {
        if (value <= TimeSpan.Zero)
        {
            errors.Add($"Coordination:{option} must be positive.");
        }
    }

    private static bool IsValidConnectionString(string connectionString)
    {
        try
        {
            _ = new NpgsqlConnectionStringBuilder(connectionString);
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }
}
