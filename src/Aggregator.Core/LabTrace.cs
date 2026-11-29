using System.Text.Json;

namespace Aggregator.Core;

/// <summary>Opt-in local run recording. Each process owns its stream; a restart appends to it.</summary>
public static class LabTrace
{
    private static readonly string? Path = Environment.GetEnvironmentVariable("INDIGO_LAB_TRACE");
    private static readonly Lock Gate = new();
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private static bool _failed;
    public static bool Enabled => !string.IsNullOrEmpty(Path) && !Volatile.Read(ref _failed);

    public static void Write(string kind, object data)
    {
        lock (Gate)
        {
            if (!Enabled) return;
            try
            {
                var entry = JsonSerializer.Serialize(new { at = DateTimeOffset.UtcNow, kind, data }, Json);
                File.AppendAllText(Path!, entry + "\n");
            }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException)
            {
                Volatile.Write(ref _failed, true);
                Console.Error.WriteLine($"Lab recording stopped: {error.Message}");
            }
        }
    }
}
