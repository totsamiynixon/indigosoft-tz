namespace Aggregator.Ingestion.Writing.Persistence;

internal enum WriteErrorKind
{
    /// <summary>The database or the network is temporarily unavailable: retry the whole batch as it is.</summary>
    Transient,

    /// <summary>
    /// The data itself cannot be written: the database refuses it (SQLSTATE class 22, or class 23 except the unique-violation arbiter) or the
    /// driver cannot even encode it (see <see cref="WriteErrors.Classify"/>). The same record fails the same way every time: bisect to isolate it.
    /// </summary>
    Data,

    /// <summary>Schema drift or a bug (42xxx, 0A000, XX000, anything unrecognised): never bisect, retry at the long backoff.</summary>
    System,
}
