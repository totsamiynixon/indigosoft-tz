using System.Buffers.Binary;
using System.Globalization;
using System.IO.Hashing;
using Aggregator.Core;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Writing.Buffering;

/// <summary>Publish one immutable file per ticket. Readers never hold the input journal lock.</summary>
internal sealed class StagedDeliveryQueue(IOptions<WritingOptions> options) : IDeferredBatchQueue<TickBatch>
{
    private readonly DirectoryInfo _directory = Directory.CreateDirectory(Path.Combine(
        options.Value.StagedJournalDirectory ?? Path.Combine(options.Value.DiskBufferDirectory, "in-flight"), "delivery"));

    public async Task PrepareAsync(TickBatch batch, CancellationToken ct)
    {
        // The input journal serializes admissions and remains durable until the rename succeeds.
        var bytes = BatchSerializer.Serialize(batch);
        var used = _directory.EnumerateFiles("*.batch").Sum(PendingBytes);
        if (used > 0 && used + bytes.Length + sizeof(uint) > options.Value.DiskBufferMaxBytes)
            throw new IOException("The staged delivery queue is full.");

        var temporary = PreparedPath(batch.CommandId);
        await using (var file = new FileStream(temporary, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            var checksum = new byte[sizeof(uint)];
            BinaryPrimitives.WriteUInt32LittleEndian(checksum, Crc32.HashToUInt32(bytes));
            await file.WriteAsync(checksum, ct);
            await file.WriteAsync(bytes, ct);
            file.Flush(flushToDisk: true);
        }
    }

    public void Publish(long ticket, Guid batchId)
    {
        var path = ReadyPath(ticket, batchId);
        if (File.Exists(path)) return;
        var temporary = PreparedPath(batchId);
        var bytes = new FileInfo(temporary).Length;
        File.Move(temporary, path);
        if (LabTrace.Enabled) LabTrace.Write("delivery.append", new { batch = batchId, bytes });
    }

    private string PreparedPath(Guid id) => Path.Combine(_directory.FullName, $"{id:N}.tmp");

    private string ReadyPath(long ticket, Guid id) => Path.Combine(_directory.FullName,
        string.Create(CultureInfo.InvariantCulture, $"{ticket:D20}-{id:N}.batch"));

    private static long PendingBytes(FileInfo file)
    {
        try { return file.Length; }
        catch (FileNotFoundException) { return 0; } // A reader just completed this ticket.
    }

    public async Task<DeferredBatch<TickBatch>?> PeekAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var head = Head();
        if (head is null) return null;
        await using var file = new FileStream(head.FullName, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete);
        if (file.Length < sizeof(uint)) throw new InvalidDataException($"Incomplete delivery file {head.Name}.");
        var checksum = new byte[sizeof(uint)];
        await file.ReadExactlyAsync(checksum, ct);
        var bytes = new byte[checked((int)file.Length - sizeof(uint))];
        await file.ReadExactlyAsync(bytes, ct);
        if (BinaryPrimitives.ReadUInt32LittleEndian(checksum) != Crc32.HashToUInt32(bytes))
            throw new InvalidDataException($"Damaged delivery file {head.Name}.");
        return new(long.Parse(head.Name.AsSpan(0, 20), CultureInfo.InvariantCulture), BatchSerializer.Deserialize(bytes));
    }

    public Task CompleteAsync(long ticket, Guid id, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        File.Delete(ReadyPath(ticket, id));
        if (LabTrace.Enabled) LabTrace.Write("delivery.release", new { batch = id });
        return Task.CompletedTask;
    }

    private FileInfo? Head() => _directory.EnumerateFiles("*.batch").MinBy(f => f.Name, StringComparer.Ordinal);
}
