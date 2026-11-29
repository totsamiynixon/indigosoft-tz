using Aggregator.Ingestion.Writing.Persistence;
using AwesomeAssertions;
using Npgsql;

namespace Aggregator.UnitTests.Ingestion.Writing;

public sealed class WriteErrorsTests
{
    [Theory]
    [InlineData("57P01", nameof(WriteErrorKind.Transient))] // admin shutdown
    [InlineData("40001", nameof(WriteErrorKind.Transient))] // serialization failure
    [InlineData("57014", nameof(WriteErrorKind.Transient))] // query canceled (statement timeout)
    [InlineData("23505", nameof(WriteErrorKind.Transient))] // unique violation from a concurrent writer: retried as-is
    [InlineData("22P02", nameof(WriteErrorKind.Data))]
    [InlineData("22001", nameof(WriteErrorKind.Data))]
    [InlineData("23502", nameof(WriteErrorKind.Data))]
    [InlineData("23514", nameof(WriteErrorKind.Data))]
    [InlineData("42P01", nameof(WriteErrorKind.System))]
    [InlineData("42703", nameof(WriteErrorKind.System))]
    [InlineData("0A000", nameof(WriteErrorKind.System))]
    [InlineData("XX000", nameof(WriteErrorKind.System))]
    public void Postgres_errors_are_classified_by_sqlstate(string sqlState, string expected) =>
        WriteErrors.Classify(Kit.Postgres(sqlState)).ToString().Should().Be(expected);

    [Fact]
    public void Network_failures_and_timeouts_are_transient_even_when_wrapped()
    {
        WriteErrors.Classify(new NpgsqlException("down", new IOException())).Should().Be(WriteErrorKind.Transient);
        WriteErrors.Classify(new TimeoutException()).Should().Be(WriteErrorKind.Transient);
        WriteErrors.Classify(new InvalidOperationException("wrapper", new TimeoutException())).Should().Be(WriteErrorKind.Transient);
    }

    [Fact]
    public void Unknown_exceptions_are_system_errors() =>
        WriteErrors.Classify(new InvalidOperationException()).Should().Be(WriteErrorKind.System);
}
