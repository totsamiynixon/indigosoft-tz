using System.Net.Sockets;
using System.Text;
using Npgsql;
using Polly.Timeout;

namespace Aggregator.Ingestion.Writing.Persistence;

internal static class WriteErrors
{
    private const string ConnectionExceptionClass = "08";
    private const string DataExceptionClass = "22";
    private const string IntegrityConstraintClass = "23";

    /// <summary>
    /// Walks the exception chain from the outside in: the first PostgreSQL, timeout or I/O exception decides. Without one the exception
    /// is a data error when it is a client-side value exception, and a system error otherwise.
    /// <para>
    /// A client-side value exception (<see cref="InvalidCastException"/>, <see cref="FormatException"/>, <see cref="OverflowException"/>,
    /// <see cref="EncoderFallbackException"/>) is what the driver throws when it cannot encode a value, for example a timestamp with a
    /// non-zero offset or a lone UTF-16 surrogate. It is deterministic per record, so it is a data error: treated as a system error it
    /// would be retried for ever and one record would hold up every provider behind it. The record is quarantined, never dropped.
    /// Only top-level value errors qualify. A nested format error can also indicate a broken connection string.
    /// </para>
    /// </summary>
    public static WriteErrorKind Classify(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            switch (current)
            {
                case PostgresException postgres:
                    return ClassifyPostgres(postgres);
                case NpgsqlException { IsTransient: true }:
                case TimeoutException or TimeoutRejectedException or IOException or SocketException or OperationCanceledException:
                    return WriteErrorKind.Transient;
            }

        }

        return exception is InvalidCastException or FormatException or OverflowException or EncoderFallbackException
            ? WriteErrorKind.Data : WriteErrorKind.System;
    }

    public static bool IsDataError(Exception exception) => Classify(exception) == WriteErrorKind.Data;

    /// <summary>The SQLSTATE of the first PostgreSQL error in the exception chain; without one, the type name of the root cause.</summary>
    public static string CodeOf(Exception exception) =>
        FindPostgres(exception)?.SqlState ?? exception.GetBaseException().GetType().Name;

    /// <summary>
    /// What is stored as the reason of a quarantined record: the SQLSTATE with the database's message text, which names the problem but
    /// carries no row data, or the type and message of the client-side exception.
    /// </summary>
    public static string Describe(Exception exception)
    {
        if (FindPostgres(exception) is { } postgres)
        {
            return $"SQLSTATE {postgres.SqlState}: {postgres.MessageText}";
        }

        var root = exception.GetBaseException();
        return $"{root.GetType().Name}: {root.Message}";
    }

    private static PostgresException? FindPostgres(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is PostgresException postgres)
            {
                return postgres;
            }
        }

        return null;
    }

    private static WriteErrorKind ClassifyPostgres(PostgresException exception)
    {
        var state = exception.SqlState;

        // 57014: statement timeout. 23505: a concurrent writer inserted the same key, the retry sees its rows.
        // 25006: a failover left the node read-only for a moment. Class 08: connection problems.
        if (exception.IsTransient
            || state is PostgresErrorCodes.QueryCanceled or PostgresErrorCodes.UniqueViolation or PostgresErrorCodes.ReadOnlySqlTransaction
            || state.StartsWith(ConnectionExceptionClass, StringComparison.Ordinal))
        {
            return WriteErrorKind.Transient;
        }

        return state.StartsWith(DataExceptionClass, StringComparison.Ordinal) || state.StartsWith(IntegrityConstraintClass, StringComparison.Ordinal)
            ? WriteErrorKind.Data
            : WriteErrorKind.System;
    }

}
