using Aggregator.Core;
using Aggregator.Ingestion.Writing.Batching;
using Aggregator.Modules.Ticks.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly.Retry;
using Polly;

namespace Aggregator.Ingestion.Writing.Persistence;

/// <summary>
/// The single retry point of the write path: one Polly pipeline around <see cref="WriteTickBatch"/> (every attempt is a fresh scope and
/// transaction inside the module). Transient and system failures are retried without limit with exponential backoff and jitter,
/// system failures always at the maximum delay, each attempt under its own timeout. A data failure goes to the
/// <see cref="PoisonIsolator"/>, which uses the same pipeline (and the same failure budget) for the pieces.
/// </summary>
internal sealed class ResilientBatchStore
{
    private static readonly ResiliencePropertyKey<FailureBudget> BudgetKey = new("aggregator.write.failure-budget");

    private readonly bool _retryWholeBatch;
    private readonly WriteTickBatch _writeBatch;
    private readonly PoisonIsolator _isolator;
    private readonly WritingOptions _options;
    private readonly TimeProvider _time;
    private readonly ILogger<ResilientBatchStore> _logger;
    private readonly ResiliencePipeline _pipeline;

    /// <param name="jitter">Source of random numbers in [0, 1) for the backoff jitter; null = <see cref="Random.Shared"/>.</param>
    public ResilientBatchStore(
        WriteTickBatch writeBatch,
        PoisonIsolator isolator,
        IOptions<WritingOptions> options,
        TimeProvider time,
        ILogger<ResilientBatchStore> logger,
        Func<double>? jitter = null,
        IDurableBatchJournal<TickBatch, BatchOutcome>? journal = null)
    {
        _retryWholeBatch = journal is not null;
        _writeBatch = writeBatch;
        _isolator = isolator;
        _options = options.Value;
        _time = time;
        _logger = logger;
        _pipeline = new ResiliencePipelineBuilder { TimeProvider = time }
            .AddRetry(new RetryStrategyOptions
            {
                MaxRetryAttempts = int.MaxValue,
                BackoffType = DelayBackoffType.Exponential,
                UseJitter = true,
                Delay = _options.WriteRetryBaseDelay,
                MaxDelay = _options.WriteRetryMaxDelay,
                Randomizer = jitter ?? Random.Shared.NextDouble,
                ShouldHandle = args => ValueTask.FromResult(ShouldRetry(args)),
                DelayGenerator = args => ValueTask.FromResult(LongBackoffForSystemErrors(args)),
                OnRetry = args =>
                {
                    AggregatorTelemetry.WriteRetries.Add(1);
                    var failure = args.Outcome.Exception!;
                    var kind = WriteErrors.Classify(failure);
                    _logger.WriteRetry(kind == WriteErrorKind.System ? LogLevel.Error : LogLevel.Warning, failure, kind, args.AttemptNumber + 1, args.RetryDelay);
                    return default;
                },
            })
            .AddTimeout(_options.WriteAttemptTimeout)
            .Build();
    }

    /// <summary>Writes the batch and returns once it is committed. Only cancellation ends the retrying earlier.</summary>
    public Task<BatchOutcome> WriteAsync(TickBatch command, CancellationToken cancellationToken) =>
        CommitAsync(command, FailureBudget.Unlimited(_time), cancellationToken);

    /// <summary>
    /// Like <see cref="WriteAsync"/>, but gives up (returns null) once the database has been failing for <paramref name="giveUpAfter"/>,
    /// measured from the first failure and checked at each failure, so up to one backoff step later. A commit ends a period of failing,
    /// which matters while a poison batch is bisected into several writes. The batch is then NOT necessarily written (parts of it may be)
    /// and the caller must keep all of it somewhere durable: writing it again later is idempotent.
    /// </summary>
    public async Task<BatchOutcome?> TryWriteAsync(TickBatch command, TimeSpan giveUpAfter, CancellationToken cancellationToken)
    {
        var budget = new FailureBudget(giveUpAfter, _time);
        try
        {
            return await CommitAsync(command, budget, cancellationToken);
        }
        catch (Exception ex) when (budget.Exhausted)
        {
            _logger.GivingUp(ex, giveUpAfter);
            return null;
        }
    }

    private async Task<BatchOutcome> CommitAsync(TickBatch command, FailureBudget budget, CancellationToken cancellationToken)
    {
        try
        {
            return await ExecuteWithRetryAsync(command, budget, cancellationToken);
        }
        catch (Exception ex) when (!_retryWholeBatch && WriteErrors.IsDataError(ex) && command.ItemCount() > 0)
        {
            return await _isolator.WriteAsync(command, ex, (part, token) => ExecuteWithRetryAsync(part, budget, token), cancellationToken);
        }
    }

    private async Task<BatchOutcome> ExecuteWithRetryAsync(TickBatch command, FailureBudget budget, CancellationToken cancellationToken)
    {
        var context = ResilienceContextPool.Shared.Get(cancellationToken);
        try
        {
            context.Properties.Set(BudgetKey, budget);
            var outcome = await _pipeline.ExecuteAsync(AttemptAsync, context, command);
            budget.Reset();
            return outcome;
        }
        finally
        {
            ResilienceContextPool.Shared.Return(context);
        }
    }

    private async ValueTask<BatchOutcome> AttemptAsync(ResilienceContext context, TickBatch command)
    {
        var started = _time.GetTimestamp();
        if (!_retryWholeBatch && LabTrace.Enabled)
            LabTrace.Write("db.attempt", new { batch = command.CommandId });
        var outcome = await _writeBatch(command, context.CancellationToken);
        AggregatorTelemetry.WriteDurationMs.Record(_time.GetElapsedTime(started).TotalMilliseconds);
        return outcome;
    }

    /// <summary>Counts every failed attempt; retries transient and system failures until the budget runs out.</summary>
    private bool ShouldRetry(RetryPredicateArguments<object> args)
    {
        if (args.Outcome.Exception is not { } exception || args.Context.CancellationToken.IsCancellationRequested)
        {
            return false;
        }

        var kind = WriteErrors.Classify(exception);
        AggregatorTelemetry.WriteFailures.Add(1, new KeyValuePair<string, object?>("kind", KindTag(kind)));

        // A data error is never retried as it is: the isolator bisects the batch.
        return (_retryWholeBatch || kind != WriteErrorKind.Data)
            && !(args.Context.Properties.TryGetValue(BudgetKey, out var budget) && budget.RegisterFailure());
    }

    private TimeSpan? LongBackoffForSystemErrors(RetryDelayGeneratorArguments<object> args) =>
        args.Outcome.Exception is { } exception && WriteErrors.Classify(exception) == WriteErrorKind.System
            ? _options.WriteRetryMaxDelay
            : null;

    private static string KindTag(WriteErrorKind kind) => kind switch
    {
        WriteErrorKind.Transient => "transient",
        WriteErrorKind.Data => "data",
        _ => "system",
    };
}
