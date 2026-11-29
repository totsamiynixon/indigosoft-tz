namespace Aggregator.Integrations.Core;

/// <summary>Configuration of one provider instance (bound from the "Providers" array in the host configuration).</summary>
public sealed class ProviderOptions
{
    /// <summary>Stable id, becomes TickRecord.ProviderId. Example: "alpha-1".</summary>
    public string Id { get; set; } = "";

    /// <summary>Integration type, matches <see cref="IProviderIntegration.Type"/>: "alpha", "deribit", "gamma".</summary>
    public string Type { get; set; } = "";

    public bool Enabled { get; set; } = true;
    public Uri WebSocketUrl { get; set; } = null!;
    public Uri? RestUrl { get; set; }
    public string[] Instruments { get; set; } = [];

    public TimeSpan ConnectTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>No message of any kind (data, heartbeat, ping) for this long = hung connection, reconnect.</summary>
    public TimeSpan IdleTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>The provider closes connections after this long; the reader rotates at 90% make-before-break. Null = no limit.</summary>
    public TimeSpan? MaxConnectionLifetime { get; set; }

    public int MaxMessageBytes { get; set; } = 1024 * 1024;
}
