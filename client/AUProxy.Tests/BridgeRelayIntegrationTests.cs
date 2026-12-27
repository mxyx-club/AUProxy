using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using AUProxy.Core.Config;
using AUProxy.Core.Transport;
using Xunit;

namespace AUProxy.Tests;

public sealed class BridgeRelayIntegrationTests : IDisposable
{
    private const string RelayToken = "integration-test-token";

    private readonly UdpClient _fakeDefaultImpostor;
    private readonly UdpClient _fakeHkImpostor;
    private readonly int _relayPort;
    private readonly Process _relayProcess;
    private readonly object _relayLogLock = new();
    private readonly List<string> _relayLogs = new();
    private readonly HttpClient _http = new(new SocketsHttpHandler { UseProxy = false })
    {
        Timeout = TimeSpan.FromSeconds(2),
    };

    public BridgeRelayIntegrationTests()
    {
        _fakeDefaultImpostor = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        _fakeHkImpostor = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var defaultPort = ((IPEndPoint)_fakeDefaultImpostor.Client.LocalEndPoint!).Port;
        var hkPort = ((IPEndPoint)_fakeHkImpostor.Client.LocalEndPoint!).Port;
        _relayPort = GetFreeTcpPort();

        var exePath = FindRelayBinary();
        var psi = new ProcessStartInfo
        {
            FileName = exePath,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
        };
        psi.Environment["AUPROXY_LISTEN"] = $"127.0.0.1:{_relayPort}";
        psi.Environment["AUPROXY_TOKEN"] = RelayToken;
        psi.Environment["AUPROXY_NODES"] = $"default=127.0.0.1:{defaultPort},hk=127.0.0.1:{hkPort}";

        _relayProcess = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start auproxy-relay.exe");
        _relayProcess.OutputDataReceived += (_, e) =>
        {
            if (e.Data != null) lock (_relayLogLock) _relayLogs.Add("[OUT] " + e.Data);
        };
        _relayProcess.ErrorDataReceived += (_, e) =>
        {
            if (e.Data != null) lock (_relayLogLock) _relayLogs.Add("[ERR] " + e.Data);
        };
        _relayProcess.BeginOutputReadLine();
        _relayProcess.BeginErrorReadLine();
        WaitForRelayHealth();
    }

    [Fact]
    public async Task RoundTrip_MultiNodeRouting_AndGracefulClose()
    {
        var defaultRoute = new ResolvedRoute("default.test", 22023, "default", $"ws://127.0.0.1:{_relayPort}/ws-tunnel");
        var hkRoute = new ResolvedRoute("hk.test", 22023, "hk", $"ws://127.0.0.1:{_relayPort}/ws-tunnel");

        using var defaultBridge = new LocalUdpWssBridge(defaultRoute, RelayToken);
        using var hkBridge = new LocalUdpWssBridge(hkRoute, RelayToken);
        defaultBridge.Start();
        hkBridge.Start();

        await WaitUntilAsync(() => defaultBridge.State == BridgeState.Connected && hkBridge.State == BridgeState.Connected, TimeSpan.FromSeconds(5));

        using var defaultGame = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        using var hkGame = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));

        var helloDefault = new byte[] { 0x08, 0x01, 0x02, 0x03 };
        var moveDefault = new byte[] { 0x00, 0x10, 0x20 };
        var helloHk = new byte[] { 0x08, 0x09, 0x08, 0x07 };

        await defaultGame.SendAsync(helloDefault, helloDefault.Length, new IPEndPoint(IPAddress.Loopback, defaultBridge.LocalPort));
        await defaultGame.SendAsync(moveDefault, moveDefault.Length, new IPEndPoint(IPAddress.Loopback, defaultBridge.LocalPort));
        await hkGame.SendAsync(helloHk, helloHk.Length, new IPEndPoint(IPAddress.Loopback, hkBridge.LocalPort));

        var d1 = await ReceiveWithTimeoutAsync(_fakeDefaultImpostor, TimeSpan.FromSeconds(3));
        var d2 = await ReceiveWithTimeoutAsync(_fakeDefaultImpostor, TimeSpan.FromSeconds(3));
        var h1 = await ReceiveWithTimeoutAsync(_fakeHkImpostor, TimeSpan.FromSeconds(3));

        Assert.Equal(helloDefault, d1.Buffer);
        Assert.Equal(moveDefault, d2.Buffer);
        Assert.Equal(helloHk, h1.Buffer);

        // Echo back from fake Impostor servers
        var ackReply = new byte[] { 0x0A, 0x00, 0x01 };
        var posReply = new byte[] { 0x00, 0x55, 0x66 };
        await _fakeDefaultImpostor.SendAsync(ackReply, ackReply.Length, d1.RemoteEndPoint);
        await _fakeDefaultImpostor.SendAsync(posReply, posReply.Length, d1.RemoteEndPoint);

        var c1 = await ReceiveWithTimeoutAsync(defaultGame, TimeSpan.FromSeconds(3));
        var c2 = await ReceiveWithTimeoutAsync(defaultGame, TimeSpan.FromSeconds(3));
        Assert.Equal(ackReply, c1.Buffer);
        Assert.Equal(posReply, c2.Buffer);

        defaultBridge.Stop();
        hkBridge.Stop();

        await WaitUntilAsync(async () => (await GetActiveSessionsAsync()) == 0, TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task MidSessionDisconnect_SeamlesslyResumes_ReplaysReliable_DropsStaleUnreliable_PreservesUdpPort()
    {
        using var tcpProxy = new FaultInjectingTcpProxy(_relayPort);
        tcpProxy.Start();

        var route = new ResolvedRoute("hk.test", 22023, "hk", $"ws://127.0.0.1:{tcpProxy.Port}/ws-tunnel");
        using var bridge = new LocalUdpWssBridge(
            route: route,
            relayToken: RelayToken,
            dropUnreliableOnCongestion: true,
            resumeTimeoutSeconds: 15,
            idleKeepaliveSeconds: 2,
            idleWatchdogSeconds: 10,
            reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(80), TimeSpan.FromMilliseconds(120) });

        bridge.Start();
        await WaitUntilAsync(() => bridge.State == BridgeState.Connected, TimeSpan.FromSeconds(5));

        using var fakeGame = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var bridgeEp = new IPEndPoint(IPAddress.Loopback, bridge.LocalPort);

        // Initial handshake exchange to record Impostor's view of client UDP source port.
        var initialHello = new byte[] { 0x08, 0xAA, 0xBB };
        await fakeGame.SendAsync(initialHello, initialHello.Length, bridgeEp);
        var srvInitial = await ReceiveWithTimeoutAsync(_fakeHkImpostor, TimeSpan.FromSeconds(3));
        Assert.Equal(initialHello, srvInitial.Buffer);
        var observedClientUdpEndpoint = srvInitial.RemoteEndPoint;

        var initialSrvReply = new byte[] { 0x01, 0x00, 0x01 };
        await _fakeHkImpostor.SendAsync(initialSrvReply, initialSrvReply.Length, observedClientUdpEndpoint);
        var gameInitialReply = await ReceiveWithTimeoutAsync(fakeGame, TimeSpan.FromSeconds(3));
        Assert.Equal(initialSrvReply, gameInitialReply.Buffer);

        // Sever the TCP/WS link and block new connections temporarily!
        tcpProxy.SeverAndBlock();
        await WaitUntilAsync(() => bridge.State == BridgeState.Reconnecting || bridge.State == BridgeState.Connecting, TimeSpan.FromSeconds(3));

        // During the outage, send unreliable (0x00) and reliable (0x01) packets in both directions.
        var s2cReliable = new List<byte[]>
        {
            new byte[] { 0x01, 0xC0, 0x01 },
            new byte[] { 0x01, 0xC0, 0x02 },
            new byte[] { 0x01, 0xC0, 0x03 },
        };
        for (byte i = 1; i <= 5; i++)
            await _fakeHkImpostor.SendAsync(new byte[] { 0x00, 0xF0, i }, 3, observedClientUdpEndpoint);
        foreach (var pkt in s2cReliable)
            await _fakeHkImpostor.SendAsync(pkt, pkt.Length, observedClientUdpEndpoint);

        var c2sReliable = new List<byte[]>
        {
            new byte[] { 0x01, 0xD0, 0x01 },
            new byte[] { 0x01, 0xD0, 0x02 },
        };
        for (byte i = 1; i <= 4; i++)
            await fakeGame.SendAsync(new byte[] { 0x00, 0xE0, i }, 3, bridgeEp);
        foreach (var pkt in c2sReliable)
            await fakeGame.SendAsync(pkt, pkt.Length, bridgeEp);

        await Task.Delay(150);

        // Restore network!
        tcpProxy.AllowConnections();
        await WaitUntilAsync(() => bridge.State == BridgeState.Connected && bridge.GetStats().ReconnectCount >= 1, TimeSpan.FromSeconds(5));

        // Fake game must receive ALL 3 reliable packets in order, and ZERO stale 0x00 packets.
        var gameReceived = new List<byte[]>();
        var gameDeadline = DateTime.UtcNow.AddMilliseconds(1500);
        while (DateTime.UtcNow < gameDeadline && gameReceived.Count < s2cReliable.Count)
        {
            var r = await TryReceiveAsync(fakeGame, TimeSpan.FromMilliseconds(300));
            if (r.HasValue)
                gameReceived.Add(r.Value.Buffer);
        }
        // Drain briefly to verify no unexpected trailing 0x00 packets leaked through.
        var extraGame = await TryReceiveAsync(fakeGame, TimeSpan.FromMilliseconds(200));
        Assert.Null(extraGame);
        Assert.Equal(s2cReliable.Count, gameReceived.Count);
        for (var i = 0; i < s2cReliable.Count; i++)
            Assert.Equal(s2cReliable[i], gameReceived[i]);

        // Fake Impostor must receive ALL 2 reliable packets in order from the EXACT SAME UDP source port, and ZERO stale 0x00 packets.
        var srvReceived = new List<byte[]>();
        var srvDeadline = DateTime.UtcNow.AddMilliseconds(1500);
        while (DateTime.UtcNow < srvDeadline && srvReceived.Count < c2sReliable.Count)
        {
            var r = await TryReceiveAsync(_fakeHkImpostor, TimeSpan.FromMilliseconds(300));
            if (r.HasValue)
            {
                Assert.Equal(observedClientUdpEndpoint.Port, r.Value.RemoteEndPoint.Port);
                srvReceived.Add(r.Value.Buffer);
            }
        }
        var extraSrv = await TryReceiveAsync(_fakeHkImpostor, TimeSpan.FromMilliseconds(200));
        Assert.Null(extraSrv);
        Assert.Equal(c2sReliable.Count, srvReceived.Count);
        for (var i = 0; i < c2sReliable.Count; i++)
            Assert.Equal(c2sReliable[i], srvReceived[i]);

        bridge.Stop();
        await WaitUntilAsync(async () => (await GetActiveSessionsAsync()) == 0, TimeSpan.FromSeconds(3));
    }

    private string GetRelayLogs()
    {
        lock (_relayLogLock)
            return _relayLogs.Count == 0 ? "(no output)" : string.Join(" | ", _relayLogs);
    }

    private void WaitForRelayHealth()
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        Exception? lastError = null;
        while (DateTime.UtcNow < deadline)
        {
            if (_relayProcess.HasExited)
            {
                throw new InvalidOperationException($"auproxy-relay.exe exited early ({_relayProcess.ExitCode}). logs={GetRelayLogs()}");
            }
            try
            {
                using var resp = _http.GetAsync($"http://127.0.0.1:{_relayPort}/healthz").GetAwaiter().GetResult();
                if (resp.IsSuccessStatusCode)
                    return;
                lastError = new InvalidOperationException($"HTTP {(int)resp.StatusCode}");
            }
            catch (Exception ex)
            {
                lastError = ex;
                Thread.Sleep(50);
            }
        }
        throw new TimeoutException($"auproxy-relay.exe did not become healthy on port {_relayPort}. exited={_relayProcess.HasExited} lastError={lastError?.Message} logs={GetRelayLogs()}");
    }

    private async Task<int> GetActiveSessionsAsync()
    {
        using var resp = await _http.GetAsync($"http://127.0.0.1:{_relayPort}/healthz");
        resp.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
        return doc.RootElement.GetProperty("active_sessions").GetInt32();
    }

    private static async Task<UdpReceiveResult> ReceiveWithTimeoutAsync(UdpClient client, TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        return await client.ReceiveAsync(cts.Token);
    }

    private static async Task<UdpReceiveResult?> TryReceiveAsync(UdpClient client, TimeSpan timeout)
    {
        try
        {
            using var cts = new CancellationTokenSource(timeout);
            return await client.ReceiveAsync(cts.Token);
        }
        catch (OperationCanceledException)
        {
            return null;
        }
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (predicate()) return;
            await Task.Delay(25);
        }
        throw new TimeoutException("Condition not met within timeout.");
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> predicate, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (await predicate()) return;
            await Task.Delay(25);
        }
        throw new TimeoutException("Async condition not met within timeout.");
    }

    private static int GetFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static string FindRelayBinary()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir != null)
        {
            var candidate = Path.Combine(dir.FullName, "server", "bin", "auproxy-relay.exe");
            if (File.Exists(candidate))
                return candidate;
            dir = dir.Parent;
        }
        throw new FileNotFoundException("Could not locate server/bin/auproxy-relay.exe relative to test directory.");
    }

    public void Dispose()
    {
        try
        {
            if (!_relayProcess.HasExited)
            {
                _relayProcess.Kill(entireProcessTree: true);
                _relayProcess.WaitForExit(3000);
            }
        }
        catch { }
        _relayProcess.Dispose();
        _fakeDefaultImpostor.Dispose();
        _fakeHkImpostor.Dispose();
        _http.Dispose();
    }

    private sealed class FaultInjectingTcpProxy : IDisposable
    {
        private readonly int _targetPort;
        private readonly TcpListener _listener;
        private readonly CancellationTokenSource _cts = new();
        private readonly object _lock = new();
        private readonly List<(TcpClient Client, TcpClient Upstream)> _active = new();
        private volatile bool _blockConnections;

        public int Port { get; }

        public FaultInjectingTcpProxy(int targetPort)
        {
            _targetPort = targetPort;
            _listener = new TcpListener(IPAddress.Loopback, 0);
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        }

        public void Start() => _ = Task.Run(AcceptLoopAsync);

        public void SeverAndBlock()
        {
            _blockConnections = true;
            List<(TcpClient Client, TcpClient Upstream)> snapshot;
            lock (_lock)
            {
                snapshot = _active.ToList();
                _active.Clear();
            }
            foreach (var (client, upstream) in snapshot)
            {
                try { client.Close(); } catch { }
                try { upstream.Close(); } catch { }
            }
        }

        public void AllowConnections() => _blockConnections = false;

        private async Task AcceptLoopAsync()
        {
            try
            {
                while (!_cts.IsCancellationRequested)
                {
                    var client = await _listener.AcceptTcpClientAsync(_cts.Token);
                    if (_blockConnections)
                    {
                        client.Close();
                        continue;
                    }
                    _ = Task.Run(() => ForwardAsync(client));
                }
            }
            catch { }
        }

        private async Task ForwardAsync(TcpClient client)
        {
            TcpClient? upstream = null;
            try
            {
                client.NoDelay = true;
                upstream = new TcpClient { NoDelay = true };
                await upstream.ConnectAsync(IPAddress.Loopback, _targetPort, _cts.Token);

                lock (_lock)
                {
                    if (_blockConnections)
                    {
                        client.Close();
                        upstream.Close();
                        return;
                    }
                    _active.Add((client, upstream));
                }

                await using var cs = client.GetStream();
                await using var us = upstream.GetStream();

                var t1 = cs.CopyToAsync(us, _cts.Token);
                var t2 = us.CopyToAsync(cs, _cts.Token);
                await Task.WhenAny(t1, t2);
            }
            catch { }
            finally
            {
                lock (_lock)
                {
                    if (upstream != null)
                        _active.RemoveAll(x => x.Client == client && x.Upstream == upstream);
                }
                try { client.Close(); } catch { }
                try { upstream?.Close(); } catch { }
            }
        }

        public void Dispose()
        {
            _cts.Cancel();
            SeverAndBlock();
            try { _listener.Stop(); } catch { }
            _cts.Dispose();
        }
    }
}
