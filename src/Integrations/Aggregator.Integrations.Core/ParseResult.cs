using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Core;

/// <summary>Outcome of converting one provider field: a value or a <see cref="ParseFailure"/>. Never throws for bad data.</summary>
public readonly struct ParseResult<T>
{
    private readonly T? _value;
    private readonly ParseFailure? _failure;

    private ParseResult(T? value, ParseFailure? failure)
    {
        _value = value;
        _failure = failure;
    }

    public bool IsSuccess => _failure is null;

    public T Value => IsSuccess ? _value! : throw new InvalidOperationException("Result is a failure.");

    public ParseFailure Failure => _failure ?? throw new InvalidOperationException("Result is a success.");

    public static ParseResult<T> Ok(T value) => new(value, null);

    public static ParseResult<T> Fail(string reasonCode, string reason) => new(default, new ParseFailure(reasonCode, reason));

    /// <summary>The value has the wrong shape: missing, not a number, not the expected format.</summary>
    public static ParseResult<T> SchemaViolation(string reason) => Fail(RejectReasonCodes.SchemaViolation, reason);

    /// <summary>The value is well-formed but breaks a rule: negative, out of range.</summary>
    public static ParseResult<T> RuleViolation(string reason) => Fail(RejectReasonCodes.RuleViolation, reason);

    /// <summary>
    /// Lets a chain of conversions share one <c>failure</c> variable:
    /// <c>if (!a.TryGetValue(out var x, out var failure) || !b.TryGetValue(out var y, out failure)) { use failure }</c>.
    /// </summary>
    public bool TryGetValue(out T value, out ParseFailure failure)
    {
        value = _value!;
        failure = _failure.GetValueOrDefault();
        return IsSuccess;
    }
}
