using System.Diagnostics.Metrics;
using Aggregator.Core;
using Aggregator.Ingestion.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Aggregator.Ingestion.Writing;

/// <summary>Logs "in X/s, written Y/s, queue Z%" every few seconds; the rates come from the telemetry counters, not from a second set of numbers.</summary>
internal sealed class StatsLogger(IIngestionQueue queue, TimeProvider time, ILogger<StatsLogger> logger) : BackgroundService
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(5);

    private long _received;
    private long _written;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, subscriber) =>
        {
            if (ReferenceEquals(instrument.Meter, AggregatorTelemetry.Meter) && instrument.Name is "tick.received" or "tick.written")
            {
                subscriber.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>(OnMeasurement);
        listener.Start();

        using var timer = new PeriodicTimer(Interval, time);
        var lastReceived = 0L;
        var lastWritten = 0L;
        var last = time.GetTimestamp();
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                var received = Interlocked.Read(ref _received);
                var written = Interlocked.Read(ref _written);
                var seconds = time.GetElapsedTime(last).TotalSeconds;
                last = time.GetTimestamp();

                logger.Stats(
                    (long)((received - lastReceived) / seconds),
                    (long)((written - lastWritten) / seconds),
                    (int)Math.Round(100.0 * queue.Count / queue.Capacity));
                (lastReceived, lastWritten) = (received, written);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal shutdown.
        }
    }

    private void OnMeasurement(Instrument instrument, long value, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state) =>
        Interlocked.Add(ref instrument.Name == "tick.received" ? ref _received : ref _written, value);
}
