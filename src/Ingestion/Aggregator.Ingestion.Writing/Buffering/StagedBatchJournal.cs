using Aggregator.Core;
using Aggregator.Ingestion.Writing.Persistence;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Writing.Buffering;

/// <summary>All staged writers for a deployment use one journal. Its exclusive file lock covers all three commits.</summary>
internal sealed class StagedBatchJournal(IOptions<WritingOptions> options, TimeProvider clock, ILogger<DiskBuffer> log)
    : IDurableBatchJournal<TickBatch, BatchOutcome>
{
    private readonly WritingOptions _settings = options.Value;
    private readonly string _directory = options.Value.StagedJournalDirectory
        ?? Path.Combine(options.Value.DiskBufferDirectory, "in-flight");

    // Used after the shutdown deadline. Each append opens a new segment behind the durable head.
    public bool TryAppend(TickBatch command)
    {
        using var journal = TryOpen() ?? throw new IOException("The shared staged journal is busy.");
        return journal.HeadMatches(command.CommandId) || journal.TryAppend(Admit(command));
    }

    public async Task<TickBatch?> PendingAsync(CancellationToken cancellationToken)
    {
        using var journal = await OpenAsync(cancellationToken);
        return journal.HasPending ? (await journal.TakeAsync(cancellationToken)).Command : null;
    }

    public async Task<IJournalEntry<TickBatch>> AcquireAsync(TickBatch command,
        Func<TickBatch, CancellationToken, Task<BatchOutcome>> recover, CancellationToken cancellationToken)
    {
        var journal = await OpenAsync(cancellationToken);
        try
        {
            while (journal.HasPending)
            {
                var head = await journal.TakeAsync(cancellationToken);
                if (head.Command.CommandId == command.CommandId)
                {
                    return new StagedJournalEntry(journal, head);
                }

                var recovered = await recover(head.Command, cancellationToken);
                journal.Commit(head);
                CommitReporter.Report(head.Command, recovered);
            }

            if (!journal.TryAppend(Admit(command)))
            {
                throw new IOException("Cannot reserve space for the staged batch.");
            }

            return new StagedJournalEntry(journal, await journal.TakeAsync(cancellationToken));
        }
        catch
        {
            journal.Dispose();
            throw;
        }
    }

    private async Task<DiskBuffer> OpenAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (TryOpen() is { } journal)
            {
                return journal;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), clock, cancellationToken);
        }
    }

    private TickBatch Admit(TickBatch command) =>
        command with { ValidatedAtUtc = command.ValidatedAtUtc ?? clock.GetUtcNow() };

    private DiskBuffer? TryOpen()
    {
        try
        {
            return new DiskBuffer(_settings, _directory, log, strictRecovery: true);
        }
        catch (InvalidOperationException ex) when (ex.InnerException is IOException io &&
            (io.HResult & 0xffff) is 11 or 32 or 33)
        {
            // EWOULDBLOCK on Linux, sharing/lock violation on Windows.
            return null;
        }
        catch (InvalidOperationException ex) when (ex.InnerException is IOException or UnauthorizedAccessException)
        {
            throw new IOException("Cannot open the staged journal.", ex);
        }
    }
}
