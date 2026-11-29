namespace Simulator;

internal sealed class ProviderOptions
{
    public ProviderType Type { get; set; } = ProviderType.Alpha;

    /// <summary>Name of this provider in logs and <c>/health</c>; defaults to the type.</summary>
    public string? Id { get; set; }

    public string TypeName => Type.ToString();

    public string ResolvedId => string.IsNullOrWhiteSpace(Id) ? TypeName.ToLowerInvariant() : Id;
}
