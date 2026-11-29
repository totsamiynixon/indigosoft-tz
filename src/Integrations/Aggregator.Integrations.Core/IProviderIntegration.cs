namespace Aggregator.Integrations.Core;

/// <summary>Registered in DI once per provider type by an Aggregator.Integrations.Core.* project (AddXxxIntegration).</summary>
public interface IProviderIntegration
{
    string Type { get; }
    IProviderProtocol CreateProtocol(ProviderOptions options);
    IBackfillClient? CreateBackfillClient(ProviderOptions options);
}
