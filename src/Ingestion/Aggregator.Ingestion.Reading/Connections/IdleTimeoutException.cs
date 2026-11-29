namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>No frame of any kind arrived for the idle timeout: the connection is considered hung.</summary>
internal sealed class IdleTimeoutException(string providerId, TimeSpan idle)
    : Exception($"No frame from {providerId} for {idle.TotalSeconds:0.#} s.");
