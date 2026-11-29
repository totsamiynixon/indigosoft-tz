using Aggregator.Core;
using Aggregator.Modules.Ticks.Contracts;
using Aggregator.Modules.Ticks.Postgres.Storage;
using Aggregator.Modules.Ticks.Staged.Contracts;

namespace Aggregator.Modules.Ticks.Staged;

internal sealed class StagedTicksModule(IDurableBatchJournal<TickBatch, BatchOutcome> journal, BatchTransactions transactions)
    : IStagedTicksModule, IAsyncDisposable
{
    private readonly SemaphoreSlim _gate = new(1);
    private StagedTickBatch? _active;
    private bool _disposed;

    public async Task ExecuteAsync(StoreTicksCommand command, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_active is not null) throw new InvalidOperationException("Finish the active batch before starting another.");
            var entry = await journal.AcquireAsync(command.Batch, RecoverAsync, cancellationToken);
            var batch = new StagedTickBatch(entry.Batch, transactions, entry);
            try
            {
                await batch.StoreTicksAsync(cancellationToken);
                _active = batch;
            }
            catch
            {
                batch.Dispose();
                throw;
            }
        }
        finally { _gate.Release(); }
    }

    public async Task ExecuteAsync(StoreRejectedCommand command, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken);
        try { await Active(command.BatchId).StoreRejectedAsync(cancellationToken); }
        finally { _gate.Release(); }
    }

    public async Task<BatchOutcome> ExecuteAsync(AdvanceCheckpointCommand command, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            var batch = Active(command.BatchId);
            var outcome = await batch.AdvanceCheckpointAsync(cancellationToken);
            batch.Dispose();
            _active = null;
            return outcome;
        }
        finally { _gate.Release(); }
    }

    private StagedTickBatch Active(Guid id)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return _active?.Id == id ? _active : throw new InvalidOperationException("No active batch with this ID in the current scope.");
    }

    private async Task<BatchOutcome> RecoverAsync(TickBatch previous, CancellationToken token)
    {
        // The journal holds the file lock and acknowledges this entry after all three commits succeed.
        using var batch = new StagedTickBatch(previous, transactions, entry: null);
        await batch.StoreTicksAsync(token);
        await batch.StoreRejectedAsync(token);
        return await batch.AdvanceCheckpointAsync(token);
    }

    public async ValueTask DisposeAsync()
    {
        await _gate.WaitAsync();
        try
        {
            _disposed = true;
            _active?.Dispose();
            _active = null;
        }
        finally { _gate.Release(); }
    }
}
