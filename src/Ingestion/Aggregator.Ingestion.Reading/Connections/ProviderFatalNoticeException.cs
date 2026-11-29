namespace Aggregator.Ingestion.Reading.Connections;

/// <summary>The provider announced a problem a retry will not fix (e.g. an invalid key).</summary>
internal sealed class ProviderFatalNoticeException(string code, string text)
    : Exception($"Provider notice {code}: {text}");
