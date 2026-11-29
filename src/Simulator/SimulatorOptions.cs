namespace Simulator;

/// <summary>Simulator configuration, bound from the configuration root (environment variables such as <c>Provider__Type</c>).</summary>
internal sealed class SimulatorOptions
{
    public ProviderOptions Provider { get; set; } = new();

    public TimeSpan BlockPublicationDelay { get; set; }

    public string StateDirectory { get; set; } = "simulator-state";

    /// <summary>Generated records per second.</summary>
    public double Rate { get; set; } = 300;

    /// <summary>Number of trades available to the duplicate fault.</summary>
    public int Retention { get; set; } = 100_000;

    /// <summary>Trade IDs kept for <c>GET /sent</c>; unlike the history they survive provider restarts.</summary>
    public int SentLedgerSize { get; set; } = 500_000;

    /// <summary>The server closes a connection (1001) after this long; null means no limit.</summary>
    public TimeSpan? MaxConnectionLifetime { get; set; }

    /// <summary>A heartbeat is sent when nothing else was sent to a client for this long.</summary>
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Messages queued for one client; a client that falls further behind is disconnected with 1008.</summary>
    public int SlowClientBufferLimit { get; set; } = 5_000;

    /// <summary>How often the generator loop wakes up; records are generated for the elapsed time, so this only sets the batching.</summary>
    public TimeSpan GenerationTick { get; set; } = TimeSpan.FromMilliseconds(20);

    /// <summary>Makes data generation and chaos deterministic; without it every run differs.</summary>
    public int? Seed { get; set; }

    public ChaosOptions Chaos { get; set; } = new();
}
