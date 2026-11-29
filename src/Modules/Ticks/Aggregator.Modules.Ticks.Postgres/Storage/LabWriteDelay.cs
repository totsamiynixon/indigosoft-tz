namespace Aggregator.Modules.Ticks.Postgres.Storage;

internal static class LabWriteDelay
{
    private static readonly string? SettingsFile = Environment.GetEnvironmentVariable("INDIGO_LAB_WRITE_DELAY_FILE");

    public static Task WaitAsync(CancellationToken ct)
    {
        if (SettingsFile is null) return Task.CompletedTask;

        // The lab atomically replaces this file. A batch keeps the delay it started with.
        using var file = new FileStream(SettingsFile, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete);
        using var reader = new StreamReader(file);
        var milliseconds = int.Parse(reader.ReadToEnd(), System.Globalization.CultureInfo.InvariantCulture);
        return Task.Delay(milliseconds, ct);
    }
}
