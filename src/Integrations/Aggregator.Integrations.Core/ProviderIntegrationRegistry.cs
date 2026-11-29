namespace Aggregator.Integrations.Core;

/// <summary>Resolves the <see cref="IProviderIntegration"/> of a configured provider by its <c>Type</c> (case-insensitive).</summary>
public sealed class ProviderIntegrationRegistry
{
    private readonly Dictionary<string, IProviderIntegration> _byType = new(StringComparer.OrdinalIgnoreCase);

    /// <exception cref="ArgumentException">Two integrations claim the same type (a wiring error, fail fast at startup).</exception>
    public ProviderIntegrationRegistry(IEnumerable<IProviderIntegration> integrations)
    {
        foreach (var integration in integrations)
        {
            if (!_byType.TryAdd(integration.Type, integration))
            {
                throw new ArgumentException(
                    $"Provider integration type '{integration.Type}' is registered twice: " +
                    $"{_byType[integration.Type].GetType().Name} and {integration.GetType().Name}.",
                    nameof(integrations));
            }
        }
    }

    /// <exception cref="KeyNotFoundException">No integration is registered for the type (a configuration error).</exception>
    public IProviderIntegration Get(string? type) =>
        type is not null && _byType.TryGetValue(type, out var integration)
            ? integration
            : throw new KeyNotFoundException(
                $"No provider integration is registered for type '{type}'. Known types: {string.Join(", ", _byType.Keys.Order(StringComparer.Ordinal))}.");
}
