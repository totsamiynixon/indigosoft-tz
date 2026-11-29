using System.ComponentModel;
using System.Diagnostics;
using System.Reflection;

var directory = new DirectoryInfo(AppContext.BaseDirectory);
while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "TickAggregator.slnx")))
{
    directory = directory.Parent;
}

if (directory is null)
{
    Console.Error.WriteLine("LiveLab запускается из рабочей копии решения TickAggregator.slnx.");
    return 1;
}

var start = new ProcessStartInfo("node")
{
    WorkingDirectory = directory.FullName,
    UseShellExecute = false,
    RedirectStandardInput = true,
    ArgumentList = { "lab/server.mjs", "live", Environment.GetEnvironmentVariable("TICK_STORAGE_VARIANT") ?? "AtomicBatch", "--ide", "--open" }
};
start.Environment["INDIGO_LAB_CONFIGURATION"] = Assembly.GetExecutingAssembly()
    .GetCustomAttribute<AssemblyConfigurationAttribute>()!.Configuration;

try
{
    using var server = Process.Start(start)!;
    // EOF also reaches Node when the IDE terminates this launcher without a console signal.
    Console.CancelKeyPress += (_, e) =>
    {
        e.Cancel = true;
        server.StandardInput.Close();
    };
    await server.WaitForExitAsync();
    return server.ExitCode;
}
catch (Win32Exception ex)
{
    Console.Error.WriteLine($"Не удалось запустить Node.js. Проверьте, что node доступен в PATH. {ex.Message}");
    return 1;
}
