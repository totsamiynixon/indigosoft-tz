using System.Threading.Channels;
using Simulator.Protocols;

namespace Simulator.Streaming;

/// <summary>
/// One connected client: a bounded outbound queue plus the protocol state the hub tracks for it. The queue is bounded on
/// purpose: a client that cannot keep up is kicked (1008) instead of ever blocking the generator.
/// The protocol state (subscription, last send, ping) is guarded by the hub's lock; <see cref="Kick"/> may be called from anywhere.
/// All timestamps are <see cref="TimeProvider.GetTimestamp"/> values, so clock adjustments never fire a timer.
/// </summary>
internal sealed class ClientSession : IDisposable
{
    /// <summary>How long a kicked connection may still finish an in-flight send and the close handshake before it is aborted.</summary>
    public static readonly TimeSpan CloseGrace = TimeSpan.FromSeconds(2);

    private readonly Channel<Frame> _queue;
    private readonly CancellationTokenSource _kicked = new();
    private readonly CancellationTokenSource _grace;
    private CloseRequest? _closeRequest;

    public ClientSession(long id, int queueLimit, long connectedAt, TimeProvider time)
    {
        Id = id;
        ConnectedAt = connectedAt;
        LastSentAt = connectedAt;
        _queue = Channel.CreateBounded<Frame>(new BoundedChannelOptions(queueLimit) { SingleReader = true });
        _grace = new CancellationTokenSource(Timeout.InfiniteTimeSpan, time);
    }

    public long Id { get; }

    public long ConnectedAt { get; }

    public List<Simulator.Model.MarketTick> PendingTrades { get; } = [];

    public HashSet<string> Pairs { get; } = new(StringComparer.Ordinal);
    public bool Subscribed => Pairs.Count > 0;

    public long LastSentAt { get; private set; }

    public ChannelReader<Frame> Reader => _queue.Reader;

    /// <summary>Cancelled the moment the session is kicked: stops waiting for the next frame and any send pause.</summary>
    public CancellationToken KickToken => _kicked.Token;

    /// <summary>
    /// Cancelled <see cref="CloseGrace"/> after the kick. An in-flight send is not cancelled by the kick itself, so the
    /// close frame can follow it, but it never hangs on a dead peer.
    /// </summary>
    public CancellationToken GraceToken => _grace.Token;

    public CloseRequest? CloseRequest => Volatile.Read(ref _closeRequest);

    /// <summary>Queues a frame; a full queue means the client cannot keep up, so it is kicked. Returns false once it is.</summary>
    public bool Send(Frame frame, long now)
    {
        if (_queue.Writer.TryWrite(frame))
        {
            LastSentAt = now;
            return true;
        }

        Kick(CloseRequest.SlowConsumer);
        return false;
    }

    /// <summary>Asks the connection to end; the first request wins.</summary>
    public void Kick(CloseRequest request)
    {
        if (Interlocked.CompareExchange(ref _closeRequest, request, null) is not null)
        {
            return;
        }

        _queue.Writer.TryComplete();
        _kicked.Cancel();
        _grace.CancelAfter(CloseGrace);
    }

    public void Dispose()
    {
        _kicked.Dispose();
        _grace.Dispose();
    }
}
