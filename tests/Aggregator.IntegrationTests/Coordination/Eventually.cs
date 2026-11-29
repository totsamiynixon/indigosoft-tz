using System.Diagnostics;

namespace Aggregator.IntegrationTests.Coordination;

internal static class Eventually
{
    /// <summary>Polls until the condition holds; fails with the description once the deadline passes (no fixed sleeps).</summary>
    public static async Task Holds(Func<bool> condition, string description, TimeSpan? timeout = null)
    {
        var limit = timeout ?? TimeSpan.FromSeconds(30);
        var clock = Stopwatch.StartNew();
        while (!condition())
        {
            if (clock.Elapsed > limit)
            {
                throw new TimeoutException($"Not true within {limit.TotalSeconds:0}s: {description}");
            }

            await Task.Delay(50);
        }
    }

    public static async Task HoldsAsync(Func<Task<bool>> condition, string description, TimeSpan? timeout = null)
    {
        var limit = timeout ?? TimeSpan.FromSeconds(30);
        var clock = Stopwatch.StartNew();
        while (!await condition())
        {
            if (clock.Elapsed > limit)
            {
                throw new TimeoutException($"Not true within {limit.TotalSeconds:0}s: {description}");
            }

            await Task.Delay(50);
        }
    }
}
