using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using AUProxy.Core.Config;
using AUProxy.Core.Protocol;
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

    [Fact]
    public async Task ReconnectAfterServerGraceExpiry_FailsFast_AndCleansUpNewServerSession()
    {
        var shortGracePort = GetFreeTcpPort();
        using var shortUdp = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var shortUdpPort = ((IPEndPoint)shortUdp.Client.LocalEndPoint!).Port;

        var tempCfg = Path.Combine(Path.GetTempPath(), $"auproxy-short-grace-{Guid.NewGuid():N}.json");
        await File.WriteAllTextAsync(tempCfg, $$"""
        {
          "listen_addr": "127.0.0.1:{{shortGracePort}}",
          "ws_path": "/ws-tunnel",
          "health_path": "/healthz",
          "relay_token": "{{RelayToken}}",
          "default_node": "default",
          "nodes": {
            "default": "127.0.0.1:{{shortUdpPort}}"
          },
          "resume_grace_seconds": 1,
          "idle_keepalive_seconds": 1,
          "read_timeout_seconds": 5,
          "write_timeout_seconds": 5
        }
        """);

        using var shortProc = Process.Start(new ProcessStartInfo
        {
            FileName = FindRelayBinary(),
            Arguments = $"-config \"{tempCfg}\"",
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
        }) ?? throw new InvalidOperationException("Failed to start short-grace relay");

        try
        {
            await WaitUntilAsync(async () =>
            {
                try
                {
                    using var r = await _http.GetAsync($"http://127.0.0.1:{shortGracePort}/healthz");
                    return r.IsSuccessStatusCode;
                }
                catch { return false; }
            }, TimeSpan.FromSeconds(5));

            using var tcpProxy = new FaultInjectingTcpProxy(shortGracePort);
            tcpProxy.Start();

            var route = new ResolvedRoute("short.test", 22023, "default", $"ws://127.0.0.1:{tcpProxy.Port}/ws-tunnel");
            using var bridge = new LocalUdpWssBridge(
                route: route,
                relayToken: RelayToken,
                resumeTimeoutSeconds: 15,
                idleKeepaliveSeconds: 1,
                idleWatchdogSeconds: 10,
                reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(100) });

            bridge.Start();
            await WaitUntilAsync(() => bridge.State == BridgeState.Connected, TimeSpan.FromSeconds(5));

            // Sever TCP and wait past the 1s server resume_grace_seconds window.
            tcpProxy.SeverAndBlock();
            await Task.Delay(1600);

            // Re-enable TCP; client sends resume=1 -> server returns 410 Gone without creating an orphan session!
            tcpProxy.AllowConnections();
            await WaitUntilAsync(() => bridge.State == BridgeState.Failed, TimeSpan.FromSeconds(5));

            await WaitUntilAsync(async () =>
            {
                using var resp = await _http.GetAsync($"http://127.0.0.1:{shortGracePort}/healthz");
                resp.EnsureSuccessStatusCode();
                using var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
                var active = doc.RootElement.GetProperty("active_sessions").GetInt32();
                var totalCreated = doc.RootElement.GetProperty("total_created").GetUInt64();
                return active == 0 && totalCreated == 1;
            }, TimeSpan.FromSeconds(3));
        }
        finally
        {
            try
            {
                if (!shortProc.HasExited)
                {
                    shortProc.Kill(entireProcessTree: true);
                    shortProc.WaitForExit(3000);
                }
            }
            catch { }
            try { File.Delete(tempCfg); } catch { }
        }
    }

    [Fact]
    public async Task UdpDeliveryFailure_DoesNotAdvanceLastAck_AndReplaysOnReconnect()
    {
        var route = new ResolvedRoute("hk.test", 22023, "hk", $"ws://127.0.0.1:{_relayPort}/ws-tunnel");
        using var bridge = new LocalUdpWssBridge(
            route: route,
            relayToken: RelayToken,
            resumeTimeoutSeconds: 10,
            idleKeepaliveSeconds: 2,
            idleWatchdogSeconds: 10,
            reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(80) });

        var failOnce = 1;
        var deliveredPayloads = new List<byte[]>();
        var deliveredLock = new object();

        bridge.SendToGameOverrideForTesting = (payload, _) =>
        {
            if (Interlocked.Exchange(ref failOnce, 0) == 1)
                return ValueTask.FromResult(LocalUdpWssBridge.UdpDeliveryResult.Failed);

            lock (deliveredLock)
                deliveredPayloads.Add(payload.ToArray());
            return ValueTask.FromResult(LocalUdpWssBridge.UdpDeliveryResult.Delivered);
        };

        bridge.Start();
        await WaitUntilAsync(() => bridge.State == BridgeState.Connected, TimeSpan.FromSeconds(5));

        using var fakeGame = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        await fakeGame.SendAsync(new byte[] { 0x08, 0x01, 0x02 }, 3, new IPEndPoint(IPAddress.Loopback, bridge.LocalPort));
        var srvInit = await ReceiveWithTimeoutAsync(_fakeHkImpostor, TimeSpan.FromSeconds(3));

        var expected = new byte[] { 0x01, 0x77, 0x88 };
        await _fakeHkImpostor.SendAsync(expected, expected.Length, srvInit.RemoteEndPoint);

        // First delivery fails -> client must reconnect without advancing last_ack and receive the replay!
        await WaitUntilAsync(() =>
        {
            lock (deliveredLock)
                return deliveredPayloads.Count == 1;
        }, TimeSpan.FromSeconds(5));

        Assert.Equal(expected, deliveredPayloads[0]);
        Assert.True(bridge.GetStats().ReconnectCount >= 1);

        bridge.Stop();
        await WaitUntilAsync(async () => (await GetActiveSessionsAsync()) == 0, TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task IdleBridge_DisposeDirectly_SendsGracefulCloseAndReleasesSessionImmediately()
    {
        var route = new ResolvedRoute("hk.test", 22023, "hk", $"ws://127.0.0.1:{_relayPort}/ws-tunnel");
        var bridge = new LocalUdpWssBridge(route, RelayToken);
        bridge.Start();
        await WaitUntilAsync(() => bridge.State == BridgeState.Connected, TimeSpan.FromSeconds(5));
        Assert.Equal(1, await GetActiveSessionsAsync());

        // Production plugin path calls Dispose() directly while send loop is idle.
        bridge.Dispose();

        await WaitUntilAsync(async () => (await GetActiveSessionsAsync()) == 0, TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task UdpDeliveryNoGameEndpoint_DoesNotSkipFrame_AndReplaysOnReconnect()
    {
        var route = new ResolvedRoute("hk.test", 22023, "hk", $"ws://127.0.0.1:{_relayPort}/ws-tunnel");
        using var bridge = new LocalUdpWssBridge(
            route: route,
            relayToken: RelayToken,
            resumeTimeoutSeconds: 10,
            idleKeepaliveSeconds: 2,
            idleWatchdogSeconds: 10,
            reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(80) });

        var noEndpointOnce = 1;
        var deliveredPayloads = new List<byte[]>();
        var deliveredLock = new object();

        bridge.SendToGameOverrideForTesting = (payload, _) =>
        {
            if (Interlocked.Exchange(ref noEndpointOnce, 0) == 1)
                return ValueTask.FromResult(LocalUdpWssBridge.UdpDeliveryResult.NoGameEndpoint);

            lock (deliveredLock)
                deliveredPayloads.Add(payload.ToArray());
            return ValueTask.FromResult(LocalUdpWssBridge.UdpDeliveryResult.Delivered);
        };

        bridge.Start();
        await WaitUntilAsync(() => bridge.State == BridgeState.Connected, TimeSpan.FromSeconds(5));

        using var fakeGame = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        await fakeGame.SendAsync(new byte[] { 0x08, 0x01, 0x02 }, 3, new IPEndPoint(IPAddress.Loopback, bridge.LocalPort));
        var srvInit = await ReceiveWithTimeoutAsync(_fakeHkImpostor, TimeSpan.FromSeconds(3));

        var expected = new byte[] { 0x01, 0x88, 0x99 };
        await _fakeHkImpostor.SendAsync(expected, expected.Length, srvInit.RemoteEndPoint);

        await WaitUntilAsync(() =>
        {
            lock (deliveredLock)
                return deliveredPayloads.Count == 1;
        }, TimeSpan.FromSeconds(5));

        Assert.Equal(expected, deliveredPayloads[0]);
        Assert.True(bridge.GetStats().ReconnectCount >= 1);

        bridge.Dispose();
        await WaitUntilAsync(async () => (await GetActiveSessionsAsync()) == 0, TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task OutboundReplayOverflowDuringDisconnect_FailsFastAndClosesServerSession()
    {
        using var tcpProxy = new FaultInjectingTcpProxy(_relayPort);
        tcpProxy.Start();

        var route = new ResolvedRoute("hk.test", 22023, "hk", $"ws://127.0.0.1:{tcpProxy.Port}/ws-tunnel");
        using var bridge = new LocalUdpWssBridge(
            route: route,
            relayToken: RelayToken,
            resumeTimeoutSeconds: 15,
            idleKeepaliveSeconds: 2,
            idleWatchdogSeconds: 10,
            reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(80) },
            replayMaxFrames: 2);

        bridge.Start();
        await WaitUntilAsync(() => bridge.State == BridgeState.Connected, TimeSpan.FromSeconds(5));

        using var fakeGame = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var bridgeEp = new IPEndPoint(IPAddress.Loopback, bridge.LocalPort);
        await fakeGame.SendAsync(new byte[] { 0x08, 0x10 }, 2, bridgeEp);
        var init = await ReceiveWithTimeoutAsync(_fakeHkImpostor, TimeSpan.FromSeconds(3));
        Assert.Equal(new byte[] { 0x08, 0x10 }, init.Buffer);

        tcpProxy.SeverAndBlock();
        await WaitUntilAsync(() => bridge.State == BridgeState.Reconnecting, TimeSpan.FromSeconds(3));

        // Send 4 reliable packets while disconnected so early frames are evicted (replayMaxFrames=2).
        for (byte i = 1; i <= 4; i++)
            await fakeGame.SendAsync(new byte[] { 0x01, 0xE0, i }, 3, bridgeEp);
        await Task.Delay(120);

        tcpProxy.AllowConnections();
        await WaitUntilAsync(() => bridge.State == BridgeState.Failed, TimeSpan.FromSeconds(5));
        await WaitUntilAsync(async () => (await GetActiveSessionsAsync()) == 0, TimeSpan.FromSeconds(3));

        var postGap = await TryReceiveAsync(_fakeHkImpostor, TimeSpan.FromMilliseconds(200));
        Assert.Null(postGap);
    }

    [Fact]
    public async Task InboundS2CSequenceGap_ReplaysMissingFrame_AndFailsFastOnPersistentGap()
    {
        // Case 1: Recoverable gap (conn 1 sends seq=1 then seq=3; conn 2 replays seq=2, 3).
        using (var listener = new TcpListener(IPAddress.Loopback, 0))
        {
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
            string? reconnectQuery = null;

            var serverTask = Task.Run(async () =>
            {
                var (ws1, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
                using (ws1)
                {
                    await SendFrameAsync(ws1, new TunnelFrame { Type = FrameType.Welcome, Flags = 0, Ack = 0 }, cts.Token);
                    await SendFrameAsync(ws1, new TunnelFrame { Type = FrameType.DataSequenced, Seq = 1, Ack = 0, Payload = new byte[] { 0x01, 0x01 } }, cts.Token);
                    await SendFrameAsync(ws1, new TunnelFrame { Type = FrameType.DataSequenced, Seq = 3, Ack = 0, Payload = new byte[] { 0x01, 0x03 } }, cts.Token);
                    await Task.Delay(300, cts.Token);
                }

                var (ws2, req2) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
                reconnectQuery = req2;
                using (ws2)
                {
                    await SendFrameAsync(ws2, new TunnelFrame { Type = FrameType.Welcome, Flags = TunnelProtocol.WelcomeFlagResumed, Ack = 0 }, cts.Token);
                    await SendFrameAsync(ws2, new TunnelFrame { Type = FrameType.DataSequenced, Seq = 2, Ack = 0, Payload = new byte[] { 0x01, 0x02 } }, cts.Token);
                    await SendFrameAsync(ws2, new TunnelFrame { Type = FrameType.DataSequenced, Seq = 3, Ack = 0, Payload = new byte[] { 0x01, 0x03 } }, cts.Token);
                    await Task.Delay(500, cts.Token);
                }
            }, cts.Token);

            var route = new ResolvedRoute("fake.test", 22023, "default", $"ws://127.0.0.1:{port}/ws-tunnel");
            using var bridge = new LocalUdpWssBridge(
                route: route,
                reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(50) });

            var delivered = new List<byte[]>();
            var delLock = new object();
            bridge.SendToGameOverrideForTesting = (payload, _) =>
            {
                lock (delLock)
                    delivered.Add(payload.ToArray());
                return ValueTask.FromResult(LocalUdpWssBridge.UdpDeliveryResult.Delivered);
            };

            bridge.Start();
            await WaitUntilAsync(() =>
            {
                lock (delLock)
                    return delivered.Count == 3;
            }, TimeSpan.FromSeconds(5));

            Assert.Contains("last_ack=1", reconnectQuery);
            Assert.Contains("resume=1", reconnectQuery);
            Assert.Equal(new byte[] { 0x01, 0x01 }, delivered[0]);
            Assert.Equal(new byte[] { 0x01, 0x02 }, delivered[1]);
            Assert.Equal(new byte[] { 0x01, 0x03 }, delivered[2]);

            bridge.Dispose();
            await serverTask;
        }

        // Case 2: Persistent gap (every connection sends seq=3 after seq=1) -> must fail fast.
        using (var listener = new TcpListener(IPAddress.Loopback, 0))
        {
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
            var connections = 0;

            var serverTask = Task.Run(async () =>
            {
                while (!cts.IsCancellationRequested && connections < 3)
                {
                    WebSocket ws;
                    try
                    {
                        (ws, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
                    }
                    catch
                    {
                        break;
                    }
                    var idx = Interlocked.Increment(ref connections);
                    using (ws)
                    {
                        var flags = idx == 1 ? (byte)0 : TunnelProtocol.WelcomeFlagResumed;
                        await SendFrameAsync(ws, new TunnelFrame { Type = FrameType.Welcome, Flags = flags, Ack = 0 }, cts.Token);
                        if (idx == 1)
                            await SendFrameAsync(ws, new TunnelFrame { Type = FrameType.DataSequenced, Seq = 1, Ack = 0, Payload = new byte[] { 0x01, 0x01 } }, cts.Token);
                        await SendFrameAsync(ws, new TunnelFrame { Type = FrameType.DataSequenced, Seq = 3, Ack = 0, Payload = new byte[] { 0x01, 0x03 } }, cts.Token);
                        await Task.Delay(250, cts.Token);
                    }
                }
            }, cts.Token);

            var route = new ResolvedRoute("fake.test", 22023, "default", $"ws://127.0.0.1:{port}/ws-tunnel");
            using var bridge = new LocalUdpWssBridge(
                route: route,
                reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(50) });
            bridge.SendToGameOverrideForTesting = (_, _) => ValueTask.FromResult(LocalUdpWssBridge.UdpDeliveryResult.Delivered);

            bridge.Start();
            await WaitUntilAsync(() => bridge.State == BridgeState.Failed, TimeSpan.FromSeconds(5));
            Assert.Equal(2, Volatile.Read(ref connections));

            cts.Cancel();
            listener.Stop();
            try { await serverTask; } catch { }
        }
    }

    [Fact]
    public async Task ShortLivedWelcomeOscillation_EscalatesBackoffAndHitsResumeTimeout()
    {
        // Case A: server sends WELCOME then immediately closes WS on every attempt.
        using (var listener = new TcpListener(IPAddress.Loopback, 0))
        {
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(6));
            var connections = 0;

            var serverTask = Task.Run(async () =>
            {
                while (!cts.IsCancellationRequested)
                {
                    WebSocket ws;
                    try
                    {
                        (ws, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
                    }
                    catch
                    {
                        break;
                    }
                    var idx = Interlocked.Increment(ref connections);
                    using (ws)
                    {
                        var flags = idx == 1 ? (byte)0 : TunnelProtocol.WelcomeFlagResumed;
                        await SendFrameAsync(ws, new TunnelFrame { Type = FrameType.Welcome, Flags = flags, Ack = 0 }, cts.Token);
                        try
                        {
                            await ws.CloseOutputAsync(WebSocketCloseStatus.InternalServerError, "flap", cts.Token);
                        }
                        catch { }
                    }
                }
            }, cts.Token);

            var route = new ResolvedRoute("flap.test", 22023, "default", $"ws://127.0.0.1:{port}/ws-tunnel");
            using var bridge = new LocalUdpWssBridge(
                route: route,
                resumeTimeoutSeconds: 1,
                reconnectBackoffOverride: new[]
                {
                    TimeSpan.FromMilliseconds(50),
                    TimeSpan.FromMilliseconds(120),
                    TimeSpan.FromMilliseconds(250),
                });

            bridge.Start();
            await WaitUntilAsync(() => bridge.State == BridgeState.Failed, TimeSpan.FromSeconds(4));
            var totalConns = Volatile.Read(ref connections);
            Assert.InRange(totalConns, 2, 10);

            cts.Cancel();
            listener.Stop();
            try { await serverTask; } catch { }
        }

        // Case B: server sends WELCOME + seq=1, but local UDP delivery fails on every attempt.
        using (var listener = new TcpListener(IPAddress.Loopback, 0))
        {
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(6));
            var connections = 0;

            var serverTask = Task.Run(async () =>
            {
                while (!cts.IsCancellationRequested)
                {
                    WebSocket ws;
                    try
                    {
                        (ws, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
                    }
                    catch
                    {
                        break;
                    }
                    var idx = Interlocked.Increment(ref connections);
                    using (ws)
                    {
                        var flags = idx == 1 ? (byte)0 : TunnelProtocol.WelcomeFlagResumed;
                        await SendFrameAsync(ws, new TunnelFrame { Type = FrameType.Welcome, Flags = flags, Ack = 0 }, cts.Token);
                        await SendFrameAsync(ws, new TunnelFrame { Type = FrameType.DataSequenced, Seq = 1, Ack = 0, Payload = new byte[] { 0x01, 0xAA } }, cts.Token);
                        await Task.Delay(250, cts.Token);
                    }
                }
            }, cts.Token);

            var route = new ResolvedRoute("flap-udp.test", 22023, "default", $"ws://127.0.0.1:{port}/ws-tunnel");
            using var bridge = new LocalUdpWssBridge(
                route: route,
                resumeTimeoutSeconds: 1,
                reconnectBackoffOverride: new[]
                {
                    TimeSpan.FromMilliseconds(50),
                    TimeSpan.FromMilliseconds(120),
                    TimeSpan.FromMilliseconds(250),
                });
            bridge.SendToGameOverrideForTesting = (_, _) => ValueTask.FromResult(LocalUdpWssBridge.UdpDeliveryResult.Failed);

            bridge.Start();
            await WaitUntilAsync(() => bridge.State == BridgeState.Failed, TimeSpan.FromSeconds(4));
            var totalConns = Volatile.Read(ref connections);
            Assert.InRange(totalConns, 2, 10);

            cts.Cancel();
            listener.Stop();
            try { await serverTask; } catch { }
        }
    }

    [Fact]
    public async Task LegacyServerWelcomeFlags0OnReconnect_FailsFastAndSendsClose()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(6));
        TunnelFrame? receivedClose = null;

        var serverTask = Task.Run(async () =>
        {
            var (ws1, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
            using (ws1)
            {
                await SendFrameAsync(ws1, new TunnelFrame { Type = FrameType.Welcome, Flags = 0, Ack = 0 }, cts.Token);
                await SendFrameAsync(ws1, new TunnelFrame { Type = FrameType.DataSequenced, Seq = 1, Ack = 0, Payload = new byte[] { 0x01, 0x11 } }, cts.Token);
                await Task.Delay(120, cts.Token);
            }

            // Legacy server ignores resume=1 and sends WELCOME(flags=0) again.
            var (ws2, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
            using (ws2)
            {
                await SendFrameAsync(ws2, new TunnelFrame { Type = FrameType.Welcome, Flags = 0, Ack = 0 }, cts.Token);
                var buf = new byte[TunnelProtocol.MaxWsFrameSize];
                var res = await ws2.ReceiveAsync(buf, cts.Token);
                if (res.MessageType == WebSocketMessageType.Binary && res.Count > 0)
                    receivedClose = TunnelProtocol.Decode(buf.AsSpan(0, res.Count));
            }
        }, cts.Token);

        var route = new ResolvedRoute("legacy.test", 22023, "default", $"ws://127.0.0.1:{port}/ws-tunnel");
        using var bridge = new LocalUdpWssBridge(
            route: route,
            reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(50) });
        bridge.SendToGameOverrideForTesting = (_, _) => ValueTask.FromResult(LocalUdpWssBridge.UdpDeliveryResult.Delivered);

        bridge.Start();
        await WaitUntilAsync(() => bridge.State == BridgeState.Failed, TimeSpan.FromSeconds(5));
        await serverTask;

        Assert.NotNull(receivedClose);
        Assert.Equal(FrameType.Close, receivedClose!.Value.Type);
        Assert.Equal(TunnelProtocol.CloseReasonNormal, receivedClose.Value.Reason);
    }

    [Fact]
    public async Task RemoteCloseFrames_FirstFrameAndMidSession_TransitionStateCorrectly()
    {
        foreach (var reason in new[] { TunnelProtocol.CloseReasonResumeIncomplete, TunnelProtocol.CloseReasonSessionMismatch })
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

            var serverTask = Task.Run(async () =>
            {
                var (ws, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
                using (ws)
                {
                    await SendFrameAsync(ws, new TunnelFrame
                    {
                        Type = FrameType.Close,
                        Reason = reason,
                        Payload = Encoding.UTF8.GetBytes("rejected"),
                    }, cts.Token);
                    await Task.Delay(200, cts.Token);
                }
            }, cts.Token);

            var route = new ResolvedRoute("close-first.test", 22023, "default", $"ws://127.0.0.1:{port}/ws-tunnel");
            using var bridge = new LocalUdpWssBridge(route);
            bridge.Start();
            await WaitUntilAsync(() => bridge.State == BridgeState.Failed, TimeSpan.FromSeconds(4));
            await serverTask;
        }

        // Mid-session remote CLOSE(reason=0) must transition to Stopped (not stay Connected).
        using (var listener = new TcpListener(IPAddress.Loopback, 0))
        {
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

            var serverTask = Task.Run(async () =>
            {
                var (ws, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
                using (ws)
                {
                    await SendFrameAsync(ws, new TunnelFrame { Type = FrameType.Welcome, Flags = 0, Ack = 0 }, cts.Token);
                    await Task.Delay(120, cts.Token);
                    await SendFrameAsync(ws, new TunnelFrame { Type = FrameType.Close, Reason = TunnelProtocol.CloseReasonNormal }, cts.Token);
                    await Task.Delay(200, cts.Token);
                }
            }, cts.Token);

            var route = new ResolvedRoute("close-mid.test", 22023, "default", $"ws://127.0.0.1:{port}/ws-tunnel");
            using var bridge = new LocalUdpWssBridge(route);
            bridge.Start();
            await WaitUntilAsync(() => bridge.State == BridgeState.Connected, TimeSpan.FromSeconds(4));
            await WaitUntilAsync(() => bridge.State == BridgeState.Stopped, TimeSpan.FromSeconds(4));
            await serverTask;
        }
    }

    [Fact]
    public async Task ServerShutdownCloseReason4_ClientFailsFastImmediately()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var serverTask = Task.Run(async () =>
        {
            var (ws, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
            using (ws)
            {
                await SendFrameAsync(ws, new TunnelFrame { Type = FrameType.Welcome, Flags = 0, Ack = 0 }, cts.Token);
                await Task.Delay(80, cts.Token);
                await SendFrameAsync(ws, new TunnelFrame
                {
                    Type = FrameType.Close,
                    Reason = TunnelProtocol.CloseReasonServerShutdown,
                    Payload = Encoding.UTF8.GetBytes("server shutdown"),
                }, cts.Token);
                await Task.Delay(200, cts.Token);
            }
        }, cts.Token);

        var route = new ResolvedRoute("shutdown.test", 22023, "default", $"ws://127.0.0.1:{port}/ws-tunnel");
        using var bridge = new LocalUdpWssBridge(route, resumeTimeoutSeconds: 30);
        bridge.Start();
        await WaitUntilAsync(() => bridge.State == BridgeState.Connected, TimeSpan.FromSeconds(4));
        await WaitUntilAsync(() => bridge.State == BridgeState.Failed, TimeSpan.FromSeconds(3));
        Assert.Equal(0, bridge.GetStats().ReconnectCount);
        await serverTask;
    }

    [Fact]
    public async Task Reconnect503Draining_FailsFast_WhileInitialConnect503Retries()
    {
        // Case A: Initial connect receives 503 once, retries, and succeeds on attempt #2.
        using (var listener = new TcpListener(IPAddress.Loopback, 0))
        {
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(6));

            var serverTask = Task.Run(async () =>
            {
                await RejectWithHttpStatusAsync(listener, 503, "Service Unavailable", cts.Token);
                var (ws, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
                using (ws)
                {
                    await SendFrameAsync(ws, new TunnelFrame { Type = FrameType.Welcome, Flags = 0, Ack = 0 }, cts.Token);
                    await Task.Delay(500, cts.Token);
                }
            }, cts.Token);

            var route = new ResolvedRoute("init503.test", 22023, "default", $"ws://127.0.0.1:{port}/ws-tunnel");
            using var bridge = new LocalUdpWssBridge(
                route: route,
                resumeTimeoutSeconds: 10,
                reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(60) });
            bridge.Start();
            await WaitUntilAsync(() => bridge.State == BridgeState.Connected, TimeSpan.FromSeconds(4));
            bridge.Dispose();
            await serverTask;
        }

        // Case B: Already connected session receives 503 on resume=1 reconnect -> must fail fast!
        using (var listener = new TcpListener(IPAddress.Loopback, 0))
        {
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(6));
            var reconnectAttempts = 0;

            var serverTask = Task.Run(async () =>
            {
                var (ws1, _) = await AcceptMinimalServerWebSocketAsync(listener, cts.Token);
                using (ws1)
                {
                    await SendFrameAsync(ws1, new TunnelFrame { Type = FrameType.Welcome, Flags = 0, Ack = 0 }, cts.Token);
                    await Task.Delay(80, cts.Token);
                }

                Interlocked.Increment(ref reconnectAttempts);
                await RejectWithHttpStatusAsync(listener, 503, "Service Unavailable", cts.Token);
            }, cts.Token);

            var route = new ResolvedRoute("resume503.test", 22023, "default", $"ws://127.0.0.1:{port}/ws-tunnel");
            using var bridge = new LocalUdpWssBridge(
                route: route,
                resumeTimeoutSeconds: 30,
                reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(50) });
            bridge.Start();
            await WaitUntilAsync(() => bridge.State == BridgeState.Failed, TimeSpan.FromSeconds(4));
            Assert.Equal(1, Volatile.Read(ref reconnectAttempts));
            await serverTask;
        }
    }

    [Fact]
    public async Task NetworkAddressChange_TriggersImmediateReconnectWithoutWaitingForWatchdog()
    {
        var route = new ResolvedRoute("hk.test", 22023, "hk", $"ws://127.0.0.1:{_relayPort}/ws-tunnel");
        using var bridge = new LocalUdpWssBridge(
            route: route,
            relayToken: RelayToken,
            resumeTimeoutSeconds: 15,
            idleKeepaliveSeconds: 2,
            idleWatchdogSeconds: 15,
            reconnectBackoffOverride: new[] { TimeSpan.FromMilliseconds(50) });

        bridge.Start();
        await WaitUntilAsync(() => bridge.State == BridgeState.Connected, TimeSpan.FromSeconds(5));

        using var fakeGame = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var bridgeEp = new IPEndPoint(IPAddress.Loopback, bridge.LocalPort);

        await fakeGame.SendAsync(new byte[] { 0x08, 0x01, 0x02 }, 3, bridgeEp);
        var srv1 = await ReceiveWithTimeoutAsync(_fakeHkImpostor, TimeSpan.FromSeconds(3));
        var originalPort = srv1.RemoteEndPoint.Port;

        var sw = Stopwatch.StartNew();
        bridge.TriggerNetworkAddressChangedForTesting();

        await WaitUntilAsync(() => bridge.State == BridgeState.Connected && bridge.GetStats().ReconnectCount >= 1, TimeSpan.FromSeconds(3));
        sw.Stop();
        Assert.True(sw.ElapsedMilliseconds < 2500, $"Expected fast reconnect on network change, took {sw.ElapsedMilliseconds}ms");

        // Verify UDP source port preserved after immediate reconnect.
        await fakeGame.SendAsync(new byte[] { 0x01, 0xAA, 0xBB }, 3, bridgeEp);
        var srv2 = await ReceiveWithTimeoutAsync(_fakeHkImpostor, TimeSpan.FromSeconds(3));
        Assert.Equal(originalPort, srv2.RemoteEndPoint.Port);
        Assert.Equal(new byte[] { 0x01, 0xAA, 0xBB }, srv2.Buffer);

        bridge.Dispose();
        await WaitUntilAsync(async () => (await GetActiveSessionsAsync()) == 0, TimeSpan.FromSeconds(3));
    }

    private static async Task RejectWithHttpStatusAsync(TcpListener listener, int statusCode, string reasonPhrase, CancellationToken ct)
    {
        using var tcp = await listener.AcceptTcpClientAsync(ct);
        await using var stream = tcp.GetStream();
        var buf = new byte[4096];
        var total = 0;
        while (total < buf.Length)
        {
            var n = await stream.ReadAsync(buf.AsMemory(total, buf.Length - total), ct);
            if (n <= 0) break;
            total += n;
            if (Encoding.ASCII.GetString(buf, 0, total).Contains("\r\n\r\n", StringComparison.Ordinal))
                break;
        }
        var resp = $"HTTP/1.1 {statusCode} {reasonPhrase}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        await stream.WriteAsync(Encoding.ASCII.GetBytes(resp), ct);
        await stream.FlushAsync(ct);
    }

    private static async Task<(WebSocket Ws, string RequestPath)> AcceptMinimalServerWebSocketAsync(TcpListener listener, CancellationToken ct)
    {
        var tcp = await listener.AcceptTcpClientAsync(ct);
        tcp.NoDelay = true;
        var stream = tcp.GetStream();
        var headerBuf = new byte[4096];
        var total = 0;
        while (total < headerBuf.Length)
        {
            var n = await stream.ReadAsync(headerBuf.AsMemory(total, headerBuf.Length - total), ct);
            if (n <= 0)
                throw new IOException("EOF reading WebSocket upgrade request.");
            total += n;
            var text = Encoding.ASCII.GetString(headerBuf, 0, total);
            var endIdx = text.IndexOf("\r\n\r\n", StringComparison.Ordinal);
            if (endIdx < 0)
                continue;

            var lines = text[..endIdx].Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
            var requestLineParts = lines[0].Split(' ');
            var requestPath = requestLineParts.Length >= 2 ? requestLineParts[1] : "/";
            string? wsKey = null;
            foreach (var line in lines.Skip(1))
            {
                if (line.StartsWith("Sec-WebSocket-Key:", StringComparison.OrdinalIgnoreCase))
                    wsKey = line["Sec-WebSocket-Key:".Length..].Trim();
            }
            if (string.IsNullOrEmpty(wsKey))
                throw new InvalidDataException("Missing Sec-WebSocket-Key.");

            var acceptBytes = SHA1.HashData(Encoding.ASCII.GetBytes(wsKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"));
            var accept = Convert.ToBase64String(acceptBytes);
            var response =
                "HTTP/1.1 101 Switching Protocols\r\n" +
                "Upgrade: websocket\r\n" +
                "Connection: Upgrade\r\n" +
                $"Sec-WebSocket-Accept: {accept}\r\n\r\n";
            var respBytes = Encoding.ASCII.GetBytes(response);
            await stream.WriteAsync(respBytes, ct);
            var ws = WebSocket.CreateFromStream(stream, isServer: true, subProtocol: null, keepAliveInterval: TimeSpan.FromSeconds(5));
            return (ws, requestPath);
        }
        throw new InvalidDataException("WebSocket upgrade header too large.");
    }

    private static Task SendFrameAsync(WebSocket ws, TunnelFrame frame, CancellationToken ct)
    {
        var encoded = TunnelProtocol.Encode(frame);
        return ws.SendAsync(encoded, WebSocketMessageType.Binary, endOfMessage: true, ct);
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
