using System.Globalization;

namespace Simulator.Generation;

// The hub serializes generation. Trade IDs may be prefetched; trade sequences reserve the exact batch.
internal sealed class TradeNumbers(string path)
{
    private long _next;
    private long _reserved;

    public void EnsureAvailable(int count)
    {
        if (_reserved - _next >= count) return;
        var size = Math.Max(1_000_000, count);
        _next = Reserve(size) - 1;
        _reserved = checked(_next + size);
    }

    public long Next() => ++_next;

    public long Reserve(int count)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
        using var lease = new FileStream(path + ".lock", FileMode.OpenOrCreate, FileAccess.Write, FileShare.None);
        long previous;
        try { previous = long.Parse(File.ReadAllText(path), CultureInfo.InvariantCulture); }
        catch (FileNotFoundException) { previous = 0; }
        using (var pending = File.Create(path + ".new"))
        {
            var upper = checked(previous + count);
            pending.Write(System.Text.Encoding.ASCII.GetBytes(upper.ToString(CultureInfo.InvariantCulture)));
            pending.Flush(flushToDisk: true);
        }

        File.Move(path + ".new", path, overwrite: true);
        return previous + 1;
    }
}
