using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography;
using AUProxy.Core.Config;
using AUProxy.Core.Protocol;

namespace AUProxy.Core.Transport;

/// <summary>
/// Loopback UDP (127.0.0.1:ephemeral) to WebSocket (wss://) tunnel bridge with:
/// - Strict single-writer serialization on ClientWebSocket
/// - Sequence-numbered replay buffer for seamless reconnect across Wi-Fi/network drops
/// - Bounded droppable queue for Hazel 0x00 unreliable datagrams (evicts oldest)
/// - Periodic idle ACK keepalive watchdog to detect silent half-open drops
/// </summary>
public sealed class LocalUdpWssBridge : IDisposable
{
    private const int AckBatchThreshold = 8;
    private static readonly TimeSpan[] DefaultReconnectBackoff =
    {
        TimeSpan.FromMilliseconds(200),
        TimeSpan.FromMilliseconds(500),
        TimeSpan.FromSeconds(1),
        TimeSpan.FromSeconds(2),
        TimeSpan.FromSeconds(3),
    };

    private readonly ResolvedRoute _route;
    private readonly string _relayToken;
    private readonly bool _dropUnreliableOnCongestion;
    private readonly TimeSpan _resumeTimeout;
    private readonly TimeSpan _idleKeepaliveInterval;
    private readonly TimeSpan _idleWatchdogTimeout;
    private readonly TimeSpan _welcomeTimeout;
    private readonly TimeSpan[] _reconnectBackoff;
    private readonly IBridgeLogger _logger;

    private readonly ReplayBuffer _replayBuf = new(512, 512 * 1024);
    private readonly DroppableUnreliableQueue _unreliableQueue = new(16);
    private readonly SemaphoreSlim _writeSignal = new(0, 1);
    private int _signalPending;

    private readonly object _lifecycleLock = new();
    private CancellationTokenSource? _cts;
    private Task? _udpTask;
    private Task? _wsSupervisorTask;
    private UdpClient? _udp;
    private volatile IPEndPoint? _gameEndpoint;
    private int _state = (int)BridgeState.Stopped;
    private int _wsAttached;
    private int _closingGracefully;
    private long _lastErrorPermanent;

    private long _s2cLastSeqLong;
    private uint _sentCursor;
    private int _unackedS2C;
    private int _needsAck;

    private long _sentSequenced;
    private long _sentUnreliable;
    private long _droppedUnreliable;
    private long _receivedSequenced;
    private long _receivedUnreliable;
    private int _reconnectCount;

    public int LocalPort { get; private set; }
    public string SessionId { get; private set; } = string.Empty;
    public string ResumeSecret { get; private set; } = string.Empty;
    public BridgeState State => (BridgeState)Volatile.Read(ref _state);
    public ResolvedRoute Route => _route;

    public event Action<BridgeState>? StateChanged;

    public LocalUdpWssBridge(
        ResolvedRoute route,
        string relayToken = "",
        bool dropUnreliableOnCongestion = true,
        int resumeTimeoutSeconds = 30,
        int idleKeepaliveSeconds = 5,
        int idleWatchdogSeconds = 15,
        IBridgeLogger? logger = null,
        TimeSpan[]? reconnectBackoffOverride = null)
    {
        _route = route ?? throw new ArgumentNullException(nameof(route));
        _relayToken = relayToken ?? string.Empty;
        _dropUnreliableOnCongestion = dropUnreliableOnCongestion;
        _resumeTimeout = TimeSpan.FromSeconds(Math.Clamp(resumeTimeoutSeconds, 1, 120));
        _idleKeepaliveInterval = TimeSpan.FromSeconds(Math.Clamp(idleKeepaliveSeconds, 1, 30));
        _idleWatchdogTimeout = TimeSpan.FromSeconds(Math.Clamp(idleWatchdogSeconds, 2, 60));
        _welcomeTimeout = TimeSpan.FromSeconds(5);
        _reconnectBackoff = (reconnectBackoffOverride is { Length: > 0 }) ? reconnectBackoffOverride : DefaultReconnectBackoff;
        _logger = logger ?? NullBridgeLogger.Instance;
    }

    public BridgeStats GetStats() => new(
        State,
        LocalPort,
        SessionId,
        Interlocked.Read(ref _sentSequenced),
        Interlocked.Read(ref _sentUnreliable),
        Interlocked.Read(ref _droppedUnreliable) + _unreliableQueue.DroppedCount,
        Interlocked.Read(ref _receivedSequenced),
        Interlocked.Read(ref _receivedUnreliable),
        Volatile.Read(ref _reconnectCount),
        _replayBuf.Count);

    public void Start()
    {
        lock (_lifecycleLock)
        {
            StopLocked(sendClose: false);

            _replayBuf.Clear();
            _unreliableQueue.Clear();
            ResetSignal();

            SessionId = Convert.ToHexString(RandomNumberGenerator.GetBytes(16)).ToLowerInvariant();
            ResumeSecret = Convert.ToHexString(RandomNumberGenerator.GetBytes(16)).ToLowerInvariant();
            Interlocked.Exchange(ref _s2cLastSeqLong, 0);
            Volatile.Write(ref _sentCursor, 0);
            Volatile.Write(ref _unackedS2C, 0);
            Volatile.Write(ref _needsAck, 0);
            Volatile.Write(ref _wsAttached, 0);
            Volatile.Write(ref _closingGracefully, 0);
            Interlocked.Exchange(ref _lastErrorPermanent, 0);
            Interlocked.Exchange(ref _sentSequenced, 0);
            Interlocked.Exchange(ref _sentUnreliable, 0);
            Interlocked.Exchange(ref _droppedUnreliable, 0);
            Interlocked.Exchange(ref _receivedSequenced, 0);
            Interlocked.Exchange(ref _receivedUnreliable, 0);
            Volatile.Write(ref _reconnectCount, 0);
            _gameEndpoint = null;

            _udp = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
            LocalPort = ((IPEndPoint)_udp.Client.LocalEndPoint!).Port;

            _cts = new CancellationTokenSource();
            var ct = _cts.Token;

            SetState(BridgeState.Connecting);
            _logger.Info($"[AUProxy] Bridge started on 127.0.0.1:{LocalPort} -> {Route.Node} ({Route.WssUrl}) sid={SessionId[..8]}");

            _udpTask = Task.Run(() => UdpReceiveLoopAsync(_udp, ct), ct);
            _wsSupervisorTask = Task.Run(() => WsConnectionSupervisorAsync(ct), ct);
        }
    }

    public void Stop()
    {
        lock (_lifecycleLock)
        {
            StopLocked(sendClose: true);
        }
    }

    private void StopLocked(bool sendClose)
    {
        var cts = _cts;
        var wsSupervisorTask = _wsSupervisorTask;
        var udpTask = _udpTask;
        var udp = _udp;

        if (cts == null && udp == null)
            return;

        if (sendClose && Volatile.Read(ref _wsAttached) == 1 && wsSupervisorTask != null)
        {
            // Ask the single writer loop to send a graceful CLOSE frame before tearing down.
            Volatile.Write(ref _closingGracefully, 1);
            SignalWriter();
            try
            {
                wsSupervisorTask.Wait(TimeSpan.FromMilliseconds(350));
            }
            catch
            {
                // Ignore shutdown wait errors.
            }
        }

        _cts = null;
        _wsSupervisorTask = null;
        _udpTask = null;
        _udp = null;
        Volatile.Write(ref _wsAttached, 0);
        Volatile.Write(ref _closingGracefully, 0);

        try { cts?.Cancel(); } catch { }
        try { udp?.Close(); } catch { }
        try { udp?.Dispose(); } catch { }

        try { wsSupervisorTask?.Wait(TimeSpan.FromMilliseconds(500)); } catch { }
        try { udpTask?.Wait(TimeSpan.FromMilliseconds(500)); } catch { }

        try { cts?.Dispose(); } catch { }

        _unreliableQueue.Clear();
        _gameEndpoint = null;
        LocalPort = 0;

        if (State != BridgeState.Failed)
            SetState(BridgeState.Stopped);
    }

    private async Task UdpReceiveLoopAsync(UdpClient udp, CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var result = await udp.ReceiveAsync(ct).ConfigureAwait(false);
                if (!result.RemoteEndPoint.Address.Equals(IPAddress.Loopback))
                    continue;

                var buffer = result.Buffer;
                if (buffer.Length == 0)
                    continue;

                if (buffer.Length > TunnelProtocol.MaxUdpPayloadSize)
                {
                    _logger.Warn($"[AUProxy] Dropped oversized local UDP packet ({buffer.Length} bytes).");
                    continue;
                }

                _gameEndpoint = result.RemoteEndPoint;

                if (_dropUnreliableOnCongestion && TunnelProtocol.IsHazelUnreliable(buffer))
                {
                    if (Volatile.Read(ref _wsAttached) == 0)
                    {
                        Interlocked.Increment(ref _droppedUnreliable);
                        continue;
                    }
                    _unreliableQueue.Enqueue(buffer);
                    SignalWriter();
                    continue;
                }

                // Sequenced packet: always retain in replay buffer (survives WS reconnects).
                _replayBuf.Push(buffer);
                SignalWriter();
            }
        }
        catch (OperationCanceledException) { }
        catch (ObjectDisposedException) { }
        catch (SocketException) { }
        catch (Exception ex)
        {
            if (!ct.IsCancellationRequested)
                _logger.Error($"[AUProxy] UDP receive loop error: {FormatExceptionChain(ex)}");
        }
    }

    private async Task WsConnectionSupervisorAsync(CancellationToken ct)
    {
        var attempt = 0;
        var everConnected = false;
        DateTime? disconnectedSinceUtc = null;

        while (!ct.IsCancellationRequested && Volatile.Read(ref _closingGracefully) == 0)
        {
            if (everConnected)
            {
                disconnectedSinceUtc ??= DateTime.UtcNow;
                if (DateTime.UtcNow - disconnectedSinceUtc.Value >= _resumeTimeout)
                {
                    _logger.Warn($"[AUProxy] Resume timeout ({_resumeTimeout.TotalSeconds:0}s) reached; stopping bridge.");
                    SetState(BridgeState.Failed);
                    break;
                }
                SetState(BridgeState.Reconnecting);
            }
            else
            {
                SetState(BridgeState.Connecting);
            }

            using var ws = new ClientWebSocket();
            ws.Options.KeepAliveInterval = _idleKeepaliveInterval;
            ws.Options.SetRequestHeader("X-Protocol-Version", TunnelProtocol.ProtocolVersion);
            ws.Options.SetRequestHeader("X-Session-Secret", ResumeSecret);
            if (!string.IsNullOrEmpty(_relayToken))
                ws.Options.SetRequestHeader("X-Relay-Token", _relayToken);

            var lastAck = (uint)Interlocked.Read(ref _s2cLastSeqLong);
            var uri = ProxyConfigModel.BuildTunnelUri(_route, SessionId, lastAck);
            var endpoint = uri.GetLeftPart(UriPartial.Path);
            if (uri.IsLoopback)
                ws.Options.Proxy = null;

            var connectedThisAttempt = false;
            try
            {
                var connectTimeoutSec = Math.Clamp(_resumeTimeout.TotalSeconds, 3, 10);
                using var connectTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                connectTimeoutCts.CancelAfter(TimeSpan.FromSeconds(connectTimeoutSec));
                try
                {
                    await ws.ConnectAsync(uri, connectTimeoutCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested && connectTimeoutCts.IsCancellationRequested)
                {
                    throw new TimeoutException($"WSS connect timed out after {connectTimeoutSec:0}s (endpoint={endpoint})");
                }

                var welcome = await ReceiveWelcomeAsync(ws, ct).ConfigureAwait(false);
                if (welcome == null)
                    throw new IOException("Server closed connection before sending WELCOME.");

                var isResumed = (welcome.Value.Flags & TunnelProtocol.WelcomeFlagResumed) != 0;
                var peerLastSeq = welcome.Value.Ack;
                if (!isResumed)
                {
                    // Fresh server-side session starts sequence numbers from 1.
                    Interlocked.Exchange(ref _s2cLastSeqLong, 0);
                }
                _replayBuf.Acknowledge(peerLastSeq);
                Volatile.Write(ref _sentCursor, peerLastSeq);
                Volatile.Write(ref _needsAck, 0);
                Volatile.Write(ref _unackedS2C, 0);

                if (everConnected)
                    Interlocked.Increment(ref _reconnectCount);

                everConnected = true;
                connectedThisAttempt = true;
                disconnectedSinceUtc = null;
                attempt = 0;

                Volatile.Write(ref _wsAttached, 1);
                SetState(BridgeState.Connected);
                SignalWriter();

                _logger.Info($"[AUProxy] WSS {(isResumed ? "resumed" : "connected")}: sid={SessionId[..8]} node={_route.Node} peer_last_seq={peerLastSeq} local_last_ack={lastAck}");

                using var connCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                var lastActivityTicks = Environment.TickCount64;

                var sendTask = WsSendLoopAsync(ws, connCts.Token);
                var recvTask = WsReceiveLoopAsync(ws, () => Interlocked.Exchange(ref lastActivityTicks, Environment.TickCount64), connCts.Token);
                var watchdogTask = IdleWatchdogLoopAsync(() => Interlocked.Read(ref lastActivityTicks), connCts.Token);

                var finished = await Task.WhenAny(sendTask, recvTask, watchdogTask).ConfigureAwait(false);

                if (!ct.IsCancellationRequested && Volatile.Read(ref _closingGracefully) == 0)
                {
                    var source = finished == sendTask ? "send loop" : finished == recvTask ? "receive loop" : "idle watchdog";
                    if (finished.IsFaulted && finished.Exception != null)
                    {
                        _logger.Warn($"[AUProxy] Active WSS {source} faulted: {FormatExceptionChain(finished.Exception)}");
                    }
                    else if (finished == recvTask)
                    {
                        _logger.Warn($"[AUProxy] Active WSS closed by remote: CloseStatus={ws.CloseStatus} Description={ws.CloseStatusDescription}");
                    }
                }

                Volatile.Write(ref _wsAttached, 0);
                _unreliableQueue.Clear();
                connCts.Cancel();

                try { await Task.WhenAll(sendTask, recvTask, watchdogTask).ConfigureAwait(false); }
                catch (OperationCanceledException) { }
                catch { }

                if (Volatile.Read(ref _closingGracefully) == 1 || ct.IsCancellationRequested)
                    break;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                Volatile.Write(ref _wsAttached, 0);
                _unreliableQueue.Clear();

                if (IsPermanentHandshakeError(ex))
                {
                    Interlocked.Exchange(ref _lastErrorPermanent, 1);
                    _logger.Error($"[AUProxy] Permanent WSS handshake error (endpoint={endpoint}, attempt={attempt + 1}): {FormatExceptionChain(ex)}");
                    SetState(BridgeState.Failed);
                    break;
                }

                _logger.Warn($"[AUProxy] WSS {(everConnected ? "reconnect" : "connect")} attempt #{attempt + 1} failed (endpoint={endpoint}): {FormatExceptionChain(ex)}");

                // Before initial connection succeeds, still retry up to _resumeTimeout so transient hiccups recover.
                disconnectedSinceUtc ??= DateTime.UtcNow;
                if (DateTime.UtcNow - disconnectedSinceUtc.Value >= _resumeTimeout)
                {
                    _logger.Error($"[AUProxy] Unable to connect within {_resumeTimeout.TotalSeconds:0}s; stopping bridge.");
                    SetState(BridgeState.Failed);
                    break;
                }
            }

            if (Volatile.Read(ref _closingGracefully) == 1 || ct.IsCancellationRequested)
                break;

            var delay = _reconnectBackoff[Math.Min(attempt, _reconnectBackoff.Length - 1)];
            if (!connectedThisAttempt)
                attempt++;
            else
                disconnectedSinceUtc = DateTime.UtcNow;

            try
            {
                await Task.Delay(delay, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task<TunnelFrame?> ReceiveWelcomeAsync(ClientWebSocket ws, CancellationToken ct)
    {
        using var welcomeCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        welcomeCts.CancelAfter(_welcomeTimeout);

        var raw = await ReceiveCompleteBinaryMessageAsync(ws, welcomeCts.Token).ConfigureAwait(false);
        if (raw == null)
            return null;

        var frame = TunnelProtocol.Decode(raw);
        if (frame.Type != FrameType.Welcome)
            throw new InvalidDataException($"Expected WELCOME frame, got {frame.Type}.");

        return frame;
    }

    private async Task WsSendLoopAsync(ClientWebSocket ws, CancellationToken ct)
    {
        var lastSendTicks = Environment.TickCount64;

        while (!ct.IsCancellationRequested && ws.State == WebSocketState.Open)
        {
            if (Volatile.Read(ref _closingGracefully) == 1)
            {
                await SendCloseBestEffortAsync(ws).ConfigureAwait(false);
                return;
            }

            // 1. Always prioritize sequenced frames (including replays on resume).
            var cursor = Volatile.Read(ref _sentCursor);
            var pending = _replayBuf.GetFramesAfter(cursor);
            if (pending.Count > 0)
            {
                foreach (var item in pending)
                {
                    if (ct.IsCancellationRequested || Volatile.Read(ref _closingGracefully) == 1)
                        break;

                    var ack = TakeAckState();
                    var bytes = TunnelProtocol.Encode(new TunnelFrame
                    {
                        Type = FrameType.DataSequenced,
                        Seq = item.Seq,
                        Ack = ack,
                        Payload = item.Payload,
                    });
                    await ws.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Binary, true, ct).ConfigureAwait(false);
                    Volatile.Write(ref _sentCursor, item.Seq);
                    Interlocked.Increment(ref _sentSequenced);
                    lastSendTicks = Environment.TickCount64;
                }
                continue;
            }

            // 2. Emit standalone ACK when batch threshold reached or idle interval elapsed.
            var elapsedMs = Environment.TickCount64 - lastSendTicks;
            if (ConsumeNeedsAck() || elapsedMs >= (long)_idleKeepaliveInterval.TotalMilliseconds)
            {
                var ack = TakeAckState();
                var ackBytes = TunnelProtocol.Encode(new TunnelFrame
                {
                    Type = FrameType.Ack,
                    Ack = ack,
                    Payload = Array.Empty<byte>(),
                });
                await ws.SendAsync(new ArraySegment<byte>(ackBytes), WebSocketMessageType.Binary, true, ct).ConfigureAwait(false);
                lastSendTicks = Environment.TickCount64;
                continue;
            }

            // 3. Only send unreliable 0x00 packets when no sequenced backlog exists.
            if (_unreliableQueue.TryDequeue(out var unrelPayload) && unrelPayload != null)
            {
                var ack = TakeAckState();
                var bytes = TunnelProtocol.Encode(new TunnelFrame
                {
                    Type = FrameType.DataUnreliable,
                    Ack = ack,
                    Payload = unrelPayload,
                });
                await ws.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Binary, true, ct).ConfigureAwait(false);
                Interlocked.Increment(ref _sentUnreliable);
                lastSendTicks = Environment.TickCount64;
                continue;
            }

            // 4. Wait until signaled or next idle ACK tick.
            var remainingMs = Math.Max(50, (int)(_idleKeepaliveInterval.TotalMilliseconds - elapsedMs));
            await _writeSignal.WaitAsync(remainingMs, ct).ConfigureAwait(false);
            Volatile.Write(ref _signalPending, 0);
        }
    }

    private async Task WsReceiveLoopAsync(ClientWebSocket ws, Action markActivity, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested && ws.State == WebSocketState.Open)
        {
            var raw = await ReceiveCompleteBinaryMessageAsync(ws, ct, markActivity).ConfigureAwait(false);
            if (raw == null)
                return;

            var frame = TunnelProtocol.Decode(raw);
            switch (frame.Type)
            {
                case FrameType.DataSequenced:
                    _replayBuf.Acknowledge(frame.Ack);
                    if (RecordServerSeq(frame.Seq))
                    {
                        Interlocked.Increment(ref _receivedSequenced);
                        await SendToGameAsync(frame.Payload).ConfigureAwait(false);
                    }
                    break;

                case FrameType.DataUnreliable:
                    _replayBuf.Acknowledge(frame.Ack);
                    Interlocked.Increment(ref _receivedUnreliable);
                    await SendToGameAsync(frame.Payload).ConfigureAwait(false);
                    break;

                case FrameType.Ack:
                    _replayBuf.Acknowledge(frame.Ack);
                    break;

                case FrameType.Close:
                    _logger.Info("[AUProxy] Server sent CLOSE frame.");
                    Volatile.Write(ref _closingGracefully, 1);
                    return;
            }
        }
    }

    private async Task IdleWatchdogLoopAsync(Func<long> getLastActivityTicks, CancellationToken ct)
    {
        var checkInterval = TimeSpan.FromMilliseconds(Math.Min(1000, Math.Max(200, _idleWatchdogTimeout.TotalMilliseconds / 4)));
        while (!ct.IsCancellationRequested)
        {
            await Task.Delay(checkInterval, ct).ConfigureAwait(false);
            var idleMs = Environment.TickCount64 - getLastActivityTicks();
            if (idleMs >= (long)_idleWatchdogTimeout.TotalMilliseconds)
            {
                _logger.Warn($"[AUProxy] WSS idle watchdog expired after {idleMs}ms; reconnecting...");
                return;
            }
        }
    }

    private async Task<byte[]?> ReceiveCompleteBinaryMessageAsync(
        ClientWebSocket ws,
        CancellationToken ct,
        Action? onActivity = null)
    {
        var buffer = new byte[TunnelProtocol.MaxWsFrameSize];
        using var ms = new MemoryStream(256);

        while (true)
        {
            ms.SetLength(0);
            WebSocketReceiveResult result;
            do
            {
                result = await ws.ReceiveAsync(new ArraySegment<byte>(buffer), ct).ConfigureAwait(false);
                onActivity?.Invoke();

                if (result.MessageType == WebSocketMessageType.Close)
                    return null;

                if (ms.Length + result.Count > TunnelProtocol.MaxWsFrameSize)
                    throw new InvalidDataException($"WebSocket frame exceeded {TunnelProtocol.MaxWsFrameSize} bytes.");

                if (result.Count > 0)
                    ms.Write(buffer, 0, result.Count);
            } while (!result.EndOfMessage);

            if (result.MessageType == WebSocketMessageType.Binary && ms.Length > 0)
                return ms.ToArray();
        }
    }

    private async Task SendToGameAsync(byte[] payload)
    {
        var udp = _udp;
        var ep = _gameEndpoint;
        if (udp == null || ep == null || payload.Length == 0)
            return;

        try
        {
            await udp.SendAsync(payload, payload.Length, ep).ConfigureAwait(false);
        }
        catch (ObjectDisposedException) { }
        catch (SocketException) { }
    }

    private async Task SendCloseBestEffortAsync(ClientWebSocket ws)
    {
        try
        {
            using var closeCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));
            var closeBytes = TunnelProtocol.Encode(new TunnelFrame
            {
                Type = FrameType.Close,
                Reason = 0,
                Payload = Array.Empty<byte>(),
            });
            await ws.SendAsync(new ArraySegment<byte>(closeBytes), WebSocketMessageType.Binary, true, closeCts.Token).ConfigureAwait(false);
            await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "client stop", closeCts.Token).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort close notification.
        }
    }

    private bool RecordServerSeq(uint seq)
    {
        var current = (uint)Interlocked.Read(ref _s2cLastSeqLong);
        if (seq <= current)
        {
            Volatile.Write(ref _needsAck, 1);
            SignalWriter();
            return false;
        }
        Interlocked.Exchange(ref _s2cLastSeqLong, seq);
        if (Interlocked.Increment(ref _unackedS2C) >= AckBatchThreshold)
        {
            Volatile.Write(ref _needsAck, 1);
            SignalWriter();
        }
        return true;
    }

    private uint TakeAckState()
    {
        Volatile.Write(ref _needsAck, 0);
        Volatile.Write(ref _unackedS2C, 0);
        return (uint)Interlocked.Read(ref _s2cLastSeqLong);
    }

    private bool ConsumeNeedsAck()
    {
        if (Interlocked.Exchange(ref _needsAck, 0) == 0)
            return false;
        Volatile.Write(ref _unackedS2C, 0);
        return true;
    }

    private void SignalWriter()
    {
        if (Interlocked.CompareExchange(ref _signalPending, 1, 0) == 0)
        {
            try { _writeSignal.Release(); } catch (SemaphoreFullException) { }
        }
    }

    private void ResetSignal()
    {
        Volatile.Write(ref _signalPending, 0);
        while (_writeSignal.CurrentCount > 0)
        {
            if (!_writeSignal.Wait(0))
                break;
        }
    }

    private void SetState(BridgeState newState)
    {
        var prev = (BridgeState)Interlocked.Exchange(ref _state, (int)newState);
        if (prev != newState)
        {
            try { StateChanged?.Invoke(newState); } catch { }
        }
    }

    /// <summary>
    /// Formats an exception and its inner chain (flattening AggregateException) with structured
    /// WebSocket, HTTP status, and Socket error details for diagnostic logging.
    /// </summary>
    public static string FormatExceptionChain(Exception ex)
    {
        var parts = new List<string>();
        var visited = new HashSet<Exception>();
        CollectExceptionDetails(ex, parts, visited);
        return string.Join(" -> ", parts);
    }

    private static void CollectExceptionDetails(Exception ex, List<string> parts, HashSet<Exception> visited)
    {
        if (!visited.Add(ex))
            return;

        if (ex is AggregateException agg)
        {
            var flat = agg.Flatten();
            if (flat.InnerExceptions.Count == 1)
            {
                CollectExceptionDetails(flat.InnerExceptions[0], parts, visited);
                return;
            }
            foreach (var inner in flat.InnerExceptions)
                CollectExceptionDetails(inner, parts, visited);
            return;
        }

        var msg = (ex.Message ?? string.Empty).Replace("\r", " ").Replace("\n", " ").Trim();
        var details = new List<string>(2);

        if (ex is WebSocketException wse)
        {
            details.Add($"WebSocketError={wse.WebSocketErrorCode}");
            details.Add($"NativeError={wse.NativeErrorCode}");
        }
        else if (ex is HttpRequestException hre && hre.StatusCode.HasValue)
        {
            details.Add($"HttpStatus={(int)hre.StatusCode.Value} ({hre.StatusCode.Value})");
        }
        else if (ex is SocketException se)
        {
            details.Add($"SocketError={se.SocketErrorCode}");
            details.Add($"NativeError={se.NativeErrorCode}");
        }

        parts.Add(details.Count > 0
            ? $"{ex.GetType().Name}: {msg} [{string.Join(", ", details)}]"
            : $"{ex.GetType().Name}: {msg}");

        if (ex.InnerException != null)
            CollectExceptionDetails(ex.InnerException, parts, visited);
    }

    private static bool IsPermanentHandshakeError(Exception ex)
    {
        var visited = new HashSet<Exception>();
        return ContainsPermanentHandshakeError(ex, visited);
    }

    private static bool ContainsPermanentHandshakeError(Exception ex, HashSet<Exception> visited)
    {
        if (!visited.Add(ex))
            return false;

        if (ex is AggregateException agg)
        {
            foreach (var inner in agg.Flatten().InnerExceptions)
            {
                if (ContainsPermanentHandshakeError(inner, visited))
                    return true;
            }
            return false;
        }

        if (ex is HttpRequestException hre && hre.StatusCode is
            HttpStatusCode.BadRequest or HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
        {
            return true;
        }

        var msg = ex.Message ?? string.Empty;
        if (msg.Contains("'401'", StringComparison.Ordinal) ||
            (msg.Contains("401", StringComparison.Ordinal) && msg.Contains("Unauthorized", StringComparison.OrdinalIgnoreCase)) ||
            msg.Contains("'403'", StringComparison.Ordinal) ||
            (msg.Contains("403", StringComparison.Ordinal) && msg.Contains("Forbidden", StringComparison.OrdinalIgnoreCase)) ||
            msg.Contains("'400'", StringComparison.Ordinal) ||
            (msg.Contains("400", StringComparison.Ordinal) && msg.Contains("Bad Request", StringComparison.OrdinalIgnoreCase)))
        {
            return true;
        }

        return ex.InnerException != null && ContainsPermanentHandshakeError(ex.InnerException, visited);
    }

    public void Dispose()
    {
        Stop();
        _writeSignal.Dispose();
    }
}
