using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Net;

namespace Aggregator.IntegrationTests.Coordination;

/// <summary>
/// Minimal in-process TCP proxy in front of the Postgres container. <see cref="CutAsync"/> drops every connection at once and
/// refuses new ones (a network partition seen from the client; the server drops its backends on the closed socket),
/// <see cref="Restore"/> listens again on the same port.
/// </summary>
internal sealed class TcpProxy : IAsyncDisposable
{
    private readonly string _targetHost;
    private readonly int _targetPort;
    private readonly ConcurrentDictionary<TcpClient, byte> _sockets = new();
    private readonly ConcurrentBag<Task> _pumps = new();
    private readonly CancellationTokenSource _lifetime = new();
    private TcpListener _listener;
    private Task _acceptLoop;

    public TcpProxy(string targetHost, int targetPort)
    {
        _targetHost = targetHost;
        _targetPort = targetPort;
        _listener = new TcpListener(IPAddress.Loopback, 0);
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _acceptLoop = AcceptLoopAsync(_listener);
    }

    public int Port { get; }

    public async Task CutAsync()
    {
        _listener.Stop();
        await _acceptLoop;
        foreach (var socket in _sockets.Keys)
        {
            socket.Dispose();
        }
    }

    public void Restore()
    {
        _listener = new TcpListener(IPAddress.Loopback, Port);
        _listener.Start();
        _acceptLoop = AcceptLoopAsync(_listener);
    }

    public async ValueTask DisposeAsync()
    {
        await _lifetime.CancelAsync();
        await CutAsync();
        await Task.WhenAll(_pumps);
        _lifetime.Dispose();
    }

    private async Task AcceptLoopAsync(TcpListener listener)
    {
        while (true)
        {
            TcpClient client;
            try
            {
                client = await listener.AcceptTcpClientAsync(_lifetime.Token);
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException or OperationCanceledException)
            {
                return; // listener stopped
            }

            _pumps.Add(ConnectAndPumpAsync(client));
        }
    }

    private async Task ConnectAndPumpAsync(TcpClient client)
    {
        var upstream = new TcpClient();
        _sockets[client] = 0;
        _sockets[upstream] = 0;
        try
        {
            await upstream.ConnectAsync(_targetHost, _targetPort, _lifetime.Token);
            await Task.WhenAny(CopyAsync(client, upstream), CopyAsync(upstream, client));
        }
        catch (Exception ex) when (ex is SocketException or IOException or ObjectDisposedException or OperationCanceledException)
        {
            // the connection was cut or the peer went away: expected here
        }
        finally
        {
            client.Dispose();
            upstream.Dispose();
            _sockets.TryRemove(client, out _);
            _sockets.TryRemove(upstream, out _);
        }
    }

    private async Task CopyAsync(TcpClient from, TcpClient to)
    {
        try
        {
            await from.GetStream().CopyToAsync(to.GetStream(), _lifetime.Token);
        }
        catch (Exception ex) when (ex is SocketException or IOException or ObjectDisposedException or InvalidOperationException or OperationCanceledException)
        {
            // one direction ended; the other one is torn down by the caller
        }
    }
}
