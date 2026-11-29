using System.Buffers.Binary;
using System.Globalization;
using System.IO.Hashing;
using System.Text.Json;
using Aggregator.Core;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Writing.Buffering;

/// <summary>
/// Segmented, append-only, strictly ordered buffer of store commands on local disk: where batches wait while the database is down.
/// <para>
/// An entry is an int32 payload length, a uint32 CRC32 of the payload and the payload itself (see <see cref="BatchSerializer"/>);
/// every append is fsynced before it returns. When the directory is opened, the first entry of a segment that is incomplete or fails
/// its CRC ends that segment: the rest is a torn tail left by a crash, and is truncated and counted.
/// </para>
/// <para>
/// A segment file is deleted only after every entry in it was committed to the database, so a crash can only replay entries,
/// never lose them. Replaying is safe because the store command is idempotent.
/// </para>
/// <para>
/// The directory belongs to one instance and is locked for as long as the buffer lives: a second instance would replay the same
/// segments, write every batch twice and find its entries deleted under it. Opening the buffer therefore fails, with a message that names
/// the setting, when the directory cannot be created, written or locked.
/// </para>
/// Thread-safe: one lock guards the state and the file I/O (the single writer appends, the single drain reads and commits).
/// The I/O is deliberately synchronous: fsync has no async form in .NET, and a few milliseconds per batch only delay the one consumer
/// that has nothing better to do while the database is down.
/// </summary>
internal sealed class DiskBuffer : IDisposable
{
    private const int HeaderSize = sizeof(int) + sizeof(uint);
    private const string SegmentPrefix = "segment-";
    private const string SegmentExtension = ".buf";
    private const string LockFileName = ".lock";
    private const string ProbeFileName = ".write-probe";
    private const string Setting = WritingOptions.SectionName + ":" + nameof(WritingOptions.DiskBufferDirectory);

    private readonly Lock _gate = new();
    private readonly Queue<BufferEntry> _entries = new();
    private readonly BufferChangeSignal _appended = new();
    private readonly BufferChangeSignal _committed = new();
    private readonly FileStream _directoryLock;
    private readonly string _directory;
    private readonly long _maxBytes;
    private readonly long _segmentBytes;
    private readonly ILogger<DiskBuffer> _logger;
    private BufferSegment? _active;
    private long _nextSegmentId = 1;
    private long _totalBytes;

    private readonly bool _strictRecovery;

    public DiskBuffer(IOptions<WritingOptions> options, ILogger<DiskBuffer> logger)
        : this(options.Value, options.Value.DiskBufferDirectory, logger, strictRecovery: false) { }

    internal DiskBuffer(WritingOptions settings, string directory, ILogger<DiskBuffer> logger, bool strictRecovery)
    {
        _strictRecovery = strictRecovery;
        _logger = logger;
        _maxBytes = settings.DiskBufferMaxBytes;
        _segmentBytes = settings.DiskBufferSegmentBytes;
        (_directory, _directoryLock) = ClaimDirectory(directory, probe: !strictRecovery);

        try
        {
            Recover();
        }
        catch
        {
            _directoryLock.Dispose();
            throw;
        }

        if (!strictRecovery)
        {
            AggregatorTelemetry.Meter.CreateObservableGauge(
                "tick.diskbuffer.bytes", () => TotalBytes, unit: "By", description: "Bytes held in the disk buffer");
        }
    }

    /// <summary>True while an appended batch has not been committed to the database yet.</summary>
    public bool HasPending
    {
        get
        {
            lock (_gate)
            {
                return _entries.Count > 0;
            }
        }
    }

    internal bool HeadMatches(Guid commandId)
    {
        lock (_gate)
        {
            return _entries.TryPeek(out var head) && Read(head).CommandId == commandId;
        }
    }

    public long TotalBytes => Volatile.Read(ref _totalBytes);

    /// <summary>
    /// Completes at the next commit (space may have been freed). Read it BEFORE checking the condition you wait for,
    /// so that a commit in between is not missed.
    /// </summary>
    public Task Committed => _committed.Next;

    private static readonly string? LabFullMarker = Environment.GetEnvironmentVariable("INDIGO_LAB_DISK_FULL_MARKER");

    /// <summary>
    /// Appends the command and fsyncs it. Returns false when the size cap is reached (the caller applies backpressure).
    /// Throws <see cref="IOException"/> or <see cref="UnauthorizedAccessException"/> when the disk cannot be written.
    /// </summary>
    public bool TryAppend(TickBatch command)
    {
        var payload = BatchSerializer.Serialize(command);
        var entry = new byte[HeaderSize + payload.Length];
        BinaryPrimitives.WriteInt32LittleEndian(entry, payload.Length);
        BinaryPrimitives.WriteUInt32LittleEndian(entry.AsSpan(sizeof(int)), Crc32.HashToUInt32(payload));
        payload.CopyTo(entry, HeaderSize);

        lock (_gate)
        {
            if ((LabFullMarker is not null && File.Exists(LabFullMarker)) || (_totalBytes > 0 && _totalBytes + entry.Length > _maxBytes))
            {
                if (LabTrace.Enabled) LabTrace.Write("disk.full", new { batch = command.CommandId });
                return false;
            }

            var segment = _active ??= CreateSegment();
            try
            {
                segment.Writer!.Write(entry);
                segment.Writer.Flush(flushToDisk: true);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                // A partial entry may be on disk, and a file whose fsync failed cannot be trusted: never append to this segment again.
                // The next append starts a new one; recovery cuts the partial tail.
                AbandonActive(segment);
                throw;
            }

            _entries.Enqueue(new BufferEntry(segment, segment.Length, payload.Length));
            segment.Length += entry.Length;
            segment.Entries++;
            Interlocked.Add(ref _totalBytes, entry.Length);

            if (segment.Length >= _segmentBytes)
            {
                CloseActive();
            }

            if (LabTrace.Enabled) LabTrace.Write("disk.append", new { batch = command.CommandId, TotalBytes });
            _appended.Raise();
            return true;
        }
    }

    /// <summary>
    /// Returns the oldest uncommitted batch, waiting for one to appear. The same batch is returned until it is committed.
    /// An entry that was damaged after it was written, or whose file is gone, cannot be replayed: it is reported loudly and skipped.
    /// </summary>
    public async ValueTask<BufferedBatch> TakeAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            Task appended;
            BufferEntry? head;
            lock (_gate)
            {
                appended = _appended.Next;
                head = _entries.TryPeek(out var peeked) ? peeked : null;
            }

            if (head is not { } entry)
            {
                await appended.WaitAsync(cancellationToken);
                continue;
            }

            try
            {
                var command = Read(entry);
                if (LabTrace.Enabled) LabTrace.Write("disk.read", new { batch = command.CommandId });
                return new BufferedBatch(entry, command);
            }
            catch (Exception ex) when (ex is InvalidDataException or EndOfStreamException or JsonException or FileNotFoundException)
            {
                WritingTelemetry.DiskBufferCorrupted.Add(1, new KeyValuePair<string, object?>("kind", "entry"));
                _logger.DiskBufferEntryUnreadable(ex, entry.Segment.Path, entry.Offset);
                if (_strictRecovery)
                {
                    throw new InvalidDataException("Cannot skip an unreadable staged batch.", ex);
                }

                Commit(entry);
            }
        }
    }

    /// <summary>Marks the batch, which must be the oldest, as stored in the database; deletes its segment when it was the last one in it.</summary>
    public void Commit(BufferedBatch batch) => Commit(batch.Entry, batch.Command.CommandId);

    public void Dispose()
    {
        lock (_gate)
        {
            CloseActive();
        }

        _directoryLock.Dispose();
    }

    /// <summary>
    /// Creates the directory if needed, proves that files can be created in it and takes the exclusive lock that keeps a second instance out.
    /// A relative directory is resolved against the working directory; the message names the full path.
    /// </summary>
    private static (string FullPath, FileStream Lock) ClaimDirectory(string configured, bool probe)
    {
        var directory = configured;
        FileStream? directoryLock = null;
        try
        {
            directory = Path.GetFullPath(configured);
            Directory.CreateDirectory(directory);
            directoryLock = new FileStream(Path.Combine(directory, LockFileName), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None, bufferSize: 1);

            if (probe)
            {
                var probePath = Path.Combine(directory, ProbeFileName);
                File.WriteAllBytes(probePath, [0]);
                File.Delete(probePath);
            }
            return (directory, directoryLock);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or NotSupportedException or ArgumentException)
        {
            directoryLock?.Dispose();
            throw new InvalidOperationException(
                $"The disk buffer directory '{directory}' cannot be used: {ex.Message} Set {Setting} to a directory that this process can create and write and that no other instance uses.",
                ex);
        }
    }

    private void Commit(BufferEntry entry, Guid? batchId = null)
    {
        lock (_gate)
        {
            if (!_entries.TryDequeue(out var head) || head != entry)
            {
                throw new InvalidOperationException("Disk buffer entries must be committed in the order they were taken.");
            }

            entry.Segment.Committed++;
            if (entry.Segment.Committed == entry.Segment.Entries)
            {
                Retire(entry.Segment);
            }

            if (LabTrace.Enabled && batchId.HasValue) LabTrace.Write("disk.release", new { batch = batchId.Value, TotalBytes });
            _committed.Raise();
        }
    }

    private BufferSegment CreateSegment()
    {
        var path = Path.Combine(_directory, string.Create(CultureInfo.InvariantCulture, $"{SegmentPrefix}{_nextSegmentId++:D10}{SegmentExtension}"));
        var writer = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.ReadWrite | FileShare.Delete, bufferSize: 0);
        return new BufferSegment(path) { Writer = writer };
    }

    private void CloseActive()
    {
        if (_active is { } segment)
        {
            segment.Writer?.Dispose();
            segment.Writer = null;
            _active = null;
        }
    }

    /// <summary>Stops appending to the segment. A file that holds no entry (the very first write failed) is deleted instead of being left behind.</summary>
    private void AbandonActive(BufferSegment segment)
    {
        CloseActive();
        if (segment.Entries == 0)
        {
            DeleteFile(segment.Path);
        }
    }

    /// <summary>Every entry of the segment is in the database: the file goes. Called with the lock held.</summary>
    private void Retire(BufferSegment segment)
    {
        if (segment == _active)
        {
            CloseActive();
        }

        Interlocked.Add(ref _totalBytes, -segment.Length);
        DeleteFile(segment.Path);
    }

    /// <summary>A file that stays behind is harmless: the next start replays a committed segment again (idempotently) and removes an empty one.</summary>
    private void DeleteFile(string path)
    {
        try
        {
            File.Delete(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.DiskBufferSegmentNotDeleted(ex, path);
            if (_strictRecovery)
            {
                throw;
            }
        }
    }

    private static TickBatch Read(BufferEntry entry)
    {
        var buffer = new byte[HeaderSize + entry.Length];
        using (var stream = new FileStream(entry.Segment.Path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete, bufferSize: 0))
        {
            stream.Seek(entry.Offset, SeekOrigin.Begin);
            stream.ReadExactly(buffer);
        }

        var payload = buffer.AsSpan(HeaderSize);
        if (BinaryPrimitives.ReadUInt32LittleEndian(buffer.AsSpan(sizeof(int))) != Crc32.HashToUInt32(payload))
        {
            throw new InvalidDataException("The entry fails its CRC check.");
        }

        return BatchSerializer.Deserialize(payload);
    }

    private void Recover()
    {
        var segments = Directory.EnumerateFiles(_directory, SegmentPrefix + "*" + SegmentExtension)
            .Select(path => (Path: path, Id: SegmentId(path)))
            .Where(segment => segment.Id is not null)
            .OrderBy(segment => segment.Id)
            .ToList();

        foreach (var (path, id) in segments)
        {
            _nextSegmentId = id!.Value + 1;
            var segment = RecoverSegment(path);
            if (segment.Entries == 0)
            {
                DeleteFile(path);
                continue;
            }

            _totalBytes += segment.Length;
        }

        if (!_strictRecovery)
        {
            _logger.DiskBufferReady(_directory, _entries.Count, _totalBytes);
        }
    }

    private BufferSegment RecoverSegment(string path)
    {
        var segment = new BufferSegment(path);
        using var stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None, bufferSize: 64 * 1024, FileOptions.SequentialScan);
        var fileLength = stream.Length;
        var header = new byte[HeaderSize];
        var payload = Array.Empty<byte>();

        while (TryReadEntry(stream, header, ref payload, out var length))
        {
            _entries.Enqueue(new BufferEntry(segment, segment.Length, length));
            segment.Length += HeaderSize + length;
            segment.Entries++;
        }

        if (segment.Length < fileLength)
        {
            if (_strictRecovery)
            {
                throw new InvalidDataException($"Staged journal requires recovery at {path}, offset {segment.Length}.");
            }

            stream.SetLength(segment.Length);
            stream.Flush(flushToDisk: true);
            WritingTelemetry.DiskBufferCorrupted.Add(1, new KeyValuePair<string, object?>("kind", "torn_tail"));
            _logger.DiskBufferTornTail(path, fileLength - segment.Length, segment.Length);
        }

        return segment;
    }

    /// <summary>Reads the next entry at the stream position; false when what follows is not a complete, valid entry.</summary>
    private static bool TryReadEntry(FileStream stream, byte[] header, ref byte[] payload, out int length)
    {
        length = 0;
        var remaining = stream.Length - stream.Position;
        if (remaining < HeaderSize)
        {
            return false;
        }

        stream.ReadExactly(header);
        length = BinaryPrimitives.ReadInt32LittleEndian(header);

        // A zero length is a zero-filled tail (a crash can leave one), not an entry: the CRC of nothing is 0 and would pass.
        if (length <= 0 || length > remaining - HeaderSize)
        {
            return false;
        }

        if (payload.Length < length)
        {
            payload = new byte[length];
        }

        stream.ReadExactly(payload, 0, length);
        return Crc32.HashToUInt32(payload.AsSpan(0, length)) == BinaryPrimitives.ReadUInt32LittleEndian(header.AsSpan(sizeof(int)));
    }

    private static long? SegmentId(string path) =>
        long.TryParse(Path.GetFileNameWithoutExtension(path).AsSpan(SegmentPrefix.Length), NumberStyles.None, CultureInfo.InvariantCulture, out var id)
            ? id
            : null;
}
