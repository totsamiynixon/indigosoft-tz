using System.Net.WebSockets;
using Microsoft.Extensions.Options;
using Simulator.Streaming;

namespace Simulator.Faults;

/// <summary>Chaos mode for long runs: every <see cref="ChaosOptions.Interval"/> it injects one random fault.</summary>
internal sealed class ChaosService : BackgroundService
{
    private static readonly WebSocketCloseStatus[] CloseCodes =
    [
        WebSocketCloseStatus.NormalClosure,
        WebSocketCloseStatus.EndpointUnavailable,
        WebSocketCloseStatus.PolicyViolation,
        WebSocketCloseStatus.InternalServerError,
    ];

    private readonly ChaosOptions _options;
    private readonly TimeProvider _time;
    private readonly ILogger<ChaosService> _logger;
    private readonly Random _random;
    private readonly (string Name, Action Inject)[] _catalogue;

    public ChaosService(FaultInjector injector, IOptions<SimulatorOptions> options, TimeProvider time, ILogger<ChaosService> logger)
    {
        _options = options.Value.Chaos;
        _time = time;
        _logger = logger;
        _random = options.Value.Seed is { } seed ? new Random(seed) : new Random();
        _catalogue =
        [
            ("disconnect", () => injector.Disconnect(new CloseRequest(CloseCodes[_random.Next(CloseCodes.Length)], "chaos"))),
            ("abort", () => injector.Disconnect(new CloseRequest(WebSocketCloseStatus.EndpointUnavailable, "chaos", Abort: true))),
            ("stall", () => injector.Stall(Seconds(5, 20))),
            ("slow", () => injector.Slow(TimeSpan.FromMilliseconds(_random.Next(100, 1000)), Seconds(5, 20))),
            ("duplicates", () => injector.Duplicates(0.05, Seconds(20, 60))),
            ("conflicts", () => injector.Conflicts(0.01, Seconds(20, 60))),
            ("burst", () => injector.Burst(_random.Next(3, 10), Seconds(5, 15))),
            ("malformed", () => injector.Malformed(_random.Next(1, 6))),
            ("unavailable", () => injector.Unavailable(StatusCodes.Status503ServiceUnavailable, Seconds(5, 15))),
            ("rate-limit", () => injector.RateLimit(_random.Next(1, 5), Seconds(5, 15))),
            ("restart", injector.Restart),
        ];
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Enabled)
        {
            return;
        }

        using var timer = new PeriodicTimer(_options.Interval, _time);
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            var (name, inject) = _catalogue[_random.Next(_catalogue.Length)];
            _logger.ChaosInjecting(name);
            inject();
        }
    }

    private TimeSpan Seconds(int min, int max) => TimeSpan.FromSeconds(_random.Next(min, max));
}
