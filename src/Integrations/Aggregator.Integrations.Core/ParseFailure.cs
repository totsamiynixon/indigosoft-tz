using Aggregator.Modules.Ticks.Contracts;

namespace Aggregator.Integrations.Core;

/// <summary>Why a field could not be converted: a stable <see cref="RejectReasonCodes"/> value plus a human readable detail.</summary>
public readonly record struct ParseFailure(string ReasonCode, string Reason)
{
    private const int MaxRawPayloadChars = 4096;
    private const int MaxReasonChars = 512;

    /// <summary>
    /// Builds the quarantine entry for the raw payload this failure was found in. Payload and reason are bounded and made storable
    /// (no NUL, no cut surrogate pair), so a huge or hostile message can neither bloat the quarantine nor make its write fail.
    /// </summary>
    public RejectedRecord ToRejection(string providerId, string rawPayload, DateTimeOffset receivedAtUtc) =>
        new(providerId, Storable(rawPayload, MaxRawPayloadChars), ReasonCode, Storable(Reason, MaxReasonChars), receivedAtUtc);

    private static string Storable(string text, int maxChars)
    {
        if (text.Length > maxChars)
        {
            // A lone surrogate cannot be encoded as UTF-8, so never cut a pair in half.
            var length = char.IsHighSurrogate(text[maxChars - 1]) ? maxChars - 1 : maxChars;
            text = $"{text.AsSpan(0, length)}... [truncated, {text.Length} chars]";
        }

        // PostgreSQL text cannot hold NUL.
        return text.Contains('\0') ? text.Replace('\0', '�') : text;
    }
}
