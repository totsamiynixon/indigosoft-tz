namespace Aggregator.Coordination.Core;

/// <summary>The exclusive claim that entitles this instance to read one provider. Disposing releases it.</summary>
public interface IProviderLock : IAsyncDisposable
{
    /// <summary>Cancelled once the claim can no longer be assumed held (the connection behind it was lost). Safe to read after disposal.</summary>
    CancellationToken Lost { get; }
}
