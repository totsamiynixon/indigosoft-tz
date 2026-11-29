using Microsoft.Extensions.Options;

namespace Simulator;

/// <summary>Fails the start with a clear message when the configuration cannot work, instead of misbehaving later.</summary>
internal sealed class SimulatorOptionsValidator : IValidateOptions<SimulatorOptions>
{
    public ValidateOptionsResult Validate(string? name, SimulatorOptions o)
    {
        var errors = new List<string>();
        Check(Enum.IsDefined(o.Provider.Type), "Provider:Type must be alpha, deribit or gamma.");
        Check(double.IsFinite(o.Rate) && o.Rate >= 0, "Rate must be a non-negative number.");
        Check(o.BlockPublicationDelay >= TimeSpan.Zero, "BlockPublicationDelay must be non-negative.");
        Check(o.Retention >= 1, "Retention must be at least 1.");
        Check(o.SentLedgerSize >= 1, "SentLedgerSize must be at least 1.");
        Check(o.MaxConnectionLifetime is null || o.MaxConnectionLifetime > TimeSpan.Zero, "MaxConnectionLifetime must be positive.");
        Check(o.HeartbeatInterval > TimeSpan.Zero, "HeartbeatInterval must be positive.");
        Check(o.GenerationTick > TimeSpan.Zero, "GenerationTick must be positive.");
        Check(o.SlowClientBufferLimit >= 6, "SlowClientBufferLimit must hold subscription replies and snapshots for three pairs.");
        Check(!o.Chaos.Enabled || o.Chaos.Interval > TimeSpan.Zero, "Chaos:Interval must be positive.");
        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);

        void Check(bool valid, string message)
        {
            if (!valid)
            {
                errors.Add(message);
            }
        }
    }
}
