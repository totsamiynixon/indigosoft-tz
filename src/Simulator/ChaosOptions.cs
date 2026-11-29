namespace Simulator;

internal sealed class ChaosOptions
{
    public bool Enabled { get; set; }

    /// <summary>How often a random fault is injected.</summary>
    public TimeSpan Interval { get; set; } = TimeSpan.FromSeconds(30);
}
