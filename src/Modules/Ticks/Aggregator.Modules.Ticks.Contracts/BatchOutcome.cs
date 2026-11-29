namespace Aggregator.Modules.Ticks.Contracts;

/// <param name="Inserted">Rows newly inserted.</param>
/// <param name="Duplicates">Same key and same content already stored (or repeated inside the batch).</param>
/// <param name="Conflicts">Same key, different content: first record kept, the new one went to quarantine (reason "conflict").</param>
/// <param name="Quarantined">Rejections processed by this call (rule violations, conflicts and the incoming Rejected list).</param>
public sealed record BatchOutcome(
    int Inserted,
    int Duplicates,
    int Conflicts,
    int Quarantined);
