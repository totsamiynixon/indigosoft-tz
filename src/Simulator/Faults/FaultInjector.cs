using System.Globalization;
using Simulator.Streaming;

namespace Simulator.Faults;

/// <summary>
/// Everything a fault can do to the provider, in one place: the control API and the chaos mode both inject through it,
/// so a fault means the same thing whoever asks and every injection is logged the same way.
/// </summary>
internal sealed class FaultInjector(StreamHub hub, FaultState faults, ILogger<FaultInjector> logger)
{
    /// <summary>Drops every connected client with <paramref name="request"/> (a close frame, or a plain TCP abort).</summary>
    public void Disconnect(CloseRequest request)
    {
        hub.DisconnectAll(request);
        Log("disconnect", request.Abort ? "abort" : $"close {(int)request.Status}");
    }

    public void Stall(TimeSpan duration)
    {
        faults.Stall(duration);
        Log("stall", For(duration));
    }

    public void Slow(TimeSpan delay, TimeSpan duration)
    {
        faults.Slow(delay, duration);
        Log("slow", string.Create(CultureInfo.InvariantCulture, $"{delay.TotalMilliseconds:0} ms {For(duration)}"));
    }

    public void Duplicates(double rate, TimeSpan duration)
    {
        faults.Duplicates(rate, duration);
        Log("duplicates", string.Create(CultureInfo.InvariantCulture, $"rate {rate} {For(duration)}"));
    }

    public void Conflicts(double rate, TimeSpan duration)
    {
        faults.Conflicts(rate, duration);
        Log("conflicts", string.Create(CultureInfo.InvariantCulture, $"rate {rate} {For(duration)}"));
    }

    public void Burst(double multiplier, TimeSpan duration)
    {
        faults.Burst(multiplier, duration);
        Log("burst", string.Create(CultureInfo.InvariantCulture, $"x{multiplier} {For(duration)}"));
    }

    public void Malformed(int count)
    {
        hub.SendMalformed(count);
        Log("malformed", string.Create(CultureInfo.InvariantCulture, $"{count} message(s)"));
    }

    public void Unavailable(int status, TimeSpan duration)
    {
        faults.Unavailable(status, duration);
        Log("unavailable", string.Create(CultureInfo.InvariantCulture, $"HTTP {status} {For(duration)}"));
    }

    public void RateLimit(int retryAfterSeconds, TimeSpan duration)
    {
        faults.RateLimit(retryAfterSeconds, duration);
        Log("rate-limit", string.Create(CultureInfo.InvariantCulture, $"Retry-After {retryAfterSeconds} s {For(duration)}"));
    }

    public void Restart()
    {
        hub.Restart();
        Log("restart", string.Empty);
    }

    public void Reset()
    {
        faults.Reset();
        Log("reset", string.Empty);
    }

    private static string For(TimeSpan duration) => string.Create(CultureInfo.InvariantCulture, $"for {duration.TotalSeconds:0.##} s");

    private void Log(string fault, string details) => logger.FaultInjected(fault, details);
}
