using Aggregator.Integrations.Core;
using Aggregator.Integrations.Core.History;
using Microsoft.Extensions.Options;

namespace Aggregator.Ingestion.Reading;

/// <summary>
/// Fails the host at startup (F28) with every configuration problem listed, so a misconfigured deployment is fixed in one round trip.
/// Generic rules are checked here; the rules of one integration are checked by letting it build the
/// parts of each enabled provider.
/// </summary>
internal sealed class ProvidersOptionsValidator(IEnumerable<IProviderIntegration> integrations) : IValidateOptions<ProvidersOptions>
{
    public ValidateOptionsResult Validate(string? name, ProvidersOptions options)
    {
        var knownTypes = integrations.Select(i => i.Type).Order(StringComparer.Ordinal).ToArray();
        var errors = new List<string>();

        foreach (var duplicate in options.GroupBy(p => p.Id, StringComparer.Ordinal).Where(g => g.Count() > 1))
        {
            errors.Add($"Provider id '{duplicate.Key}' is configured {duplicate.Count()} times.");
        }

        for (var i = 0; i < options.Count; i++)
        {
            ValidateProvider(options[i], $"{ProvidersOptions.SectionName}[{i}]", knownTypes, errors);
        }

        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }

    private void ValidateProvider(ProviderOptions p, string path, string[] knownTypes, List<string> errors)
    {
        var problemsBefore = errors.Count;
        var label = string.IsNullOrWhiteSpace(p.Id) ? path : $"{path} ('{p.Id}')";

        if (string.IsNullOrWhiteSpace(p.Id))
        {
            errors.Add($"{label}: Id is empty.");
        }

        var integration = integrations.FirstOrDefault(i => string.Equals(i.Type, p.Type, StringComparison.OrdinalIgnoreCase));
        if (integration is null)
        {
            errors.Add($"{label}: unknown integration type '{p.Type}' (known: {string.Join(", ", knownTypes)}).");
        }

        if (p.WebSocketUrl is null || !p.WebSocketUrl.IsAbsoluteUri || p.WebSocketUrl.Scheme is not ("ws" or "wss"))
        {
            errors.Add($"{label}: WebSocketUrl is missing or is not an absolute ws:// or wss:// URL.");
        }

        if (p.RestUrl is { } rest && (!rest.IsAbsoluteUri || rest.Scheme is not ("http" or "https") ||
            integration is not IHistoryIntegration))
            errors.Add($"{label}: RestUrl requires an absolute HTTP(S) URL and a supported exchange history adapter.");

        if (p.Instruments.Length == 0 || p.Instruments.Any(symbol => string.IsNullOrWhiteSpace(symbol) || symbol.Length > 32)
            || p.Instruments.Distinct(StringComparer.Ordinal).Count() != p.Instruments.Length)
        {
            errors.Add($"{label}: Instruments must contain distinct non-empty symbols of up to 32 characters.");
        }

        if (p.ConnectTimeout <= TimeSpan.Zero)
        {
            errors.Add($"{label}: ConnectTimeout must be positive.");
        }

        if (p.IdleTimeout <= TimeSpan.Zero)
        {
            errors.Add($"{label}: IdleTimeout must be positive.");
        }

        if (p.MaxConnectionLifetime is { } lifetime && lifetime <= TimeSpan.Zero)
        {
            errors.Add($"{label}: MaxConnectionLifetime must be positive or omitted.");
        }

        if (p.MaxMessageBytes <= 0)
        {
            errors.Add($"{label}: MaxMessageBytes must be positive.");
        }

        // Only a provider that is otherwise sound and will actually run: a disabled one is never built.
        if (errors.Count == problemsBefore && p.Enabled && integration is not null)
        {
            ValidateIntegrationRules(integration, p, label, errors);
        }
    }

    private static void ValidateIntegrationRules(IProviderIntegration integration, ProviderOptions p, string label, List<string> errors)
    {
        try
        {
            ProviderParts.Build(integration, p);
        }
        catch (Exception ex) when (ex is ArgumentException or InvalidOperationException)
        {
            errors.Add($"{label}: {ex.Message}");
        }
    }
}
