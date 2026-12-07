using System.Diagnostics;

namespace Aggregator.IntegrationTests.Load;

// Keep the simulators outside the measured process. Kestrel assigns a free port
// and announces it through the hosting lifetime logger.
internal sealed class SimulatorProcess : IAsyncDisposable
{
    private readonly Process _process = new();
    private bool _started;
    public async Task<Uri> StartAsync(string provider, string directory)
    {
        var start = new ProcessStartInfo("dotnet") { UseShellExecute = false, RedirectStandardOutput = true, CreateNoWindow = true };
        foreach (var arg in new[] {
            Path.Combine(AppContext.BaseDirectory, "Simulator.dll"), "--urls=http://127.0.0.1:0",
            $"--Provider:Type={provider}", $"--StateDirectory={Path.Combine(directory, provider)}",
            "--Rate=300", "--Seed=42", "--Chaos:Enabled=false", "--Logging:LogLevel:Default=Warning",
            "--Logging:LogLevel:Microsoft.Hosting.Lifetime=Information" })
            start.ArgumentList.Add(arg);
        _process.StartInfo = start;
        var listening = new TaskCompletionSource<Uri>(TaskCreationOptions.RunContinuationsAsynchronously);
        _process.OutputDataReceived += (_, e) =>
        {
            const string prefix = "Now listening on: ";
            if (e.Data is null)
            {
                listening.TrySetException(new IOException($"{provider} exited before announcing its address"));
                return;
            }
            var i = e.Data.IndexOf(prefix, StringComparison.Ordinal);
            if (i >= 0 && Uri.TryCreate(e.Data[(i + prefix.Length)..].Trim(), UriKind.Absolute, out var address))
                listening.TrySetResult(address);
        };
        _started = _process.Start();
        _process.BeginOutputReadLine();
        return await listening.Task.WaitAsync(TimeSpan.FromSeconds(30));
    }

    public async ValueTask DisposeAsync()
    {
        if (_started && !_process.HasExited)
        {
            _process.Kill();
            await _process.WaitForExitAsync();
        }
        _process.Dispose();
    }
}
