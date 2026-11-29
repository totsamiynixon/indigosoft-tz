using Microsoft.Extensions.Options;
using Simulator.Faults;
using Simulator.Generation;
using Simulator.Model;
using Simulator.Protocols;
using Simulator.Storage;

namespace Simulator.Streaming;

/// <summary>
/// The single owner of provider state: history, generator and the client registry. One lock serialises them, so a
/// snapshot, a live record and a restart can never interleave. Everything under the lock is synchronous and non-blocking
/// (a send is a <c>TryWrite</c> into a bounded queue), so a slow client costs a kick, never a stalled generator.
/// Nothing is logged while the lock is held.
/// </summary>
internal sealed class StreamHub(
    IProviderProtocol protocol,
    TrafficGenerator generator,
    TickHistory history,
    KeepAlive keepAlive,
    FaultState faults,
    IOptions<SimulatorOptions> options,
    TimeProvider time,
    ILogger<StreamHub> logger)
{
    /// <summary>The longest span one tick may catch up on, so a suspended process does not flood the history.</summary>
    private static readonly TimeSpan MaxCatchUp = TimeSpan.FromSeconds(5);

    private readonly Lock _gate = new();
    private readonly SimulatorOptions _options = options.Value;
    private ClientSession[] _sessions = [];
    private long _lastTick = time.GetTimestamp();
    private long _sessionCount;
    private bool _stopping;

    public MarketTick[] ReadHistory(string pair, bool newestFirst, Func<MarketTick, bool> include, int count)
    {
        lock (_gate) return history.Read(pair, newestFirst).Where(include).Take(count).ToArray();
    }

    public MarketTick[] ReadSequencedHistory(string instrument, long? first, long? last, bool ascending, int count)
    {
        lock (_gate)
        {
            var rows = history.Read(instrument, false).Where(t => t.TradeSequence is { } n &&
                (!first.HasValue || first <= n) && (!last.HasValue || last >= n));
            return (ascending ? rows.OrderBy(t => t.TradeSequence) : rows.OrderByDescending(t => t.TradeSequence)).Take(count).ToArray();
        }
    }

    public ClientSession Connect()
    {
        lock (_gate)
        {
            var session = new ClientSession(++_sessionCount, _options.SlowClientBufferLimit, time.GetTimestamp(), time);
            if (_stopping)
            {
                session.Kick(CloseRequest.ServerStopping);
            }
            else
            {
                _sessions = [.. _sessions, session];
            }

            return session;
        }
    }

    public void SendNotice(ClientSession session, Frame notice)
    {
        lock (_gate) session.Send(notice, time.GetTimestamp());
    }

    public void Disconnect(ClientSession session)
    {
        lock (_gate)
        {
            _sessions = [.. _sessions.Where(s => s != session)];
            session.Dispose();
        }
    }

    /// <summary>
    /// The handshake reply and the snapshot are queued under the same lock that fans out live records:
    /// the client gets neither a gap nor an overlap between the snapshot and the stream.
    /// </summary>
    public void Subscribe(ClientSession session, Subscription request)
    {
        int snapshotFrames;
        lock (_gate)
        {
            if (session.Subscribed)
            {
                return;
            }

            var now = time.GetTimestamp();
            session.Pairs.UnionWith(request.Pairs);
            if (protocol.Acknowledge(request) is { } reply)
            {
                session.Send(reply, now);
            }

            var snapshot = request.Pairs.SelectMany(pair => protocol.Snapshot(pair, history.Last(pair))).ToList();
            snapshotFrames = snapshot.Count;
            SendAll(session, snapshot, now);
        }

        logger.ClientSubscribed(session.Id, snapshotFrames);
    }

    /// <summary>Generates what is due, fans it out to the subscribed clients, then runs the per-client timers.</summary>
    public void Tick()
    {
        lock (_gate)
        {
            var now = time.GetTimestamp();
            var elapsed = TimeSpan.FromTicks(Math.Min(time.GetElapsedTime(_lastTick, now).Ticks, MaxCatchUp.Ticks));
            var records = generator.Produce(elapsed, time.GetUtcNow());
            if (Aggregator.Core.LabTrace.Enabled && records.Count > 0)
                Aggregator.Core.LabTrace.Write("exchange.trades", new { records });
            _lastTick = now;
            if (faults.IsStalled)
            {
                // The provider keeps producing (history and ledger grow), but its sockets stay silent.
                return;
            }

            Publish(records, now);
            foreach (var session in _sessions)
            {
                keepAlive.Run(session, now);
            }
        }
    }

    public void DisconnectAll(CloseRequest request)
    {
        lock (_gate)
        {
            KickAll(request);
        }
    }

    /// <summary>Clients disconnect and market history starts afresh. Reserved trade numbers survive.</summary>
    public void Restart()
    {
        lock (_gate)
        {
            history.Restart();
            KickAll(CloseRequest.ProviderRestart);
        }

        logger.ProviderRestarted();
    }

    /// <summary>The host is stopping: every client is told to go, and clients that connect from now on are turned away.</summary>
    public void Shutdown()
    {
        int clients;
        lock (_gate)
        {
            _stopping = true;
            clients = _sessions.Length;
            KickAll(CloseRequest.ServerStopping);
        }

        logger.ClosingForShutdown(clients);
    }

    /// <summary>Sends <paramref name="count"/> broken messages to every subscribed client, in between the live records.</summary>
    public void SendMalformed(int count)
    {
        var frames = MalformedFrames.Create(protocol, count);
        lock (_gate)
        {
            var now = time.GetTimestamp();
            foreach (var session in _sessions.Where(s => s.Subscribed))
            {
                SendAll(session, frames, now);
            }
        }
    }

    private void KickAll(CloseRequest request)
    {
        foreach (var session in _sessions)
        {
            session.Kick(request);
        }
    }

    /// <summary>Encodes the records once (and only if somebody listens) and queues the frames for every subscribed client.</summary>
    private void Publish(List<MarketTick> records, long now)
    {
        if (protocol is DeribitProtocol deribit)
        {
            foreach (var session in _sessions.Where(s => s.Subscribed))
            {
                session.PendingTrades.AddRange(records);
                if (session.PendingTrades.Count > 0 && time.GetElapsedTime(session.LastSentAt, now) >= TimeSpan.FromMilliseconds(100))
                {
                    session.Send(deribit.LiveBatch(session.PendingTrades), now);
                    session.PendingTrades.Clear();
                }
            }
            return;
        }

        if (records.Count == 0)
        {
            return;
        }

        foreach (var record in records)
        {
            Frame? frame = null;
            foreach (var session in _sessions)
            {
                if (session.Pairs.Contains(record.Ticker))
                {
                    frame ??= protocol.Live(record);
                    session.Send(frame.Value, now);
                }
            }
        }
    }

    private static void SendAll(ClientSession session, IReadOnlyList<Frame> frames, long now)
    {
        foreach (var frame in frames)
        {
            if (!session.Send(frame, now))
            {
                return;
            }
        }
    }
}
