namespace Aggregator.Coordination.Core;

/// <summary>The settings every coordinator shares; the ones specific to an implementation live next to it.</summary>
public sealed class CoordinationOptions
{
    /// <summary>Must be unique per running instance: the other instances tell this one apart by it.</summary>
    public string InstanceId { get; set; } = Environment.MachineName;

    /// <summary>Deadline for one call of the <see cref="IOwnershipHandler"/>: a graceful hand-over of one provider, or a start.</summary>
    public TimeSpan HandoverTimeout { get; set; } = TimeSpan.FromSeconds(15);
}
