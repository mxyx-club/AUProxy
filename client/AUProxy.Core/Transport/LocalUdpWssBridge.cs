using System.Buffers;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;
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
    internal enum UdpDeliveryResult
    {
        Delivered,
        NoGameEndpoint,
        Failed,
    }

    private const int AckBatchThreshold = 8;
    private const int UdpSocketBufferBytes = 256 * 1024;
    private const int SioUdpConnReset = -1744830452; // IOC_IN | IOC_VENDOR | 12 (Windows)
    private const int CongestionMinFrames = 16;
    private const int CongestionMinBytes = 16 * 1024;
    private const long CongestionMinAgeMs = 250;
    private const long NetworkChangeDebounceMs = 500;
    private static readonly TimeSpan[] DefaultReconnectBackoff =
    {
        TimeSpan.FromMilliseconds(150),
        TimeSpan.FromMilliseconds(300),
        TimeSpan.FromMilliseconds(600),
        TimeSpan.FromSeconds(1),
        TimeSpan.FromSeconds(2),
    };

    private readonly ResolvedRoute _route;
    private readonly string _relayToken;
    private readonly bool _dropUnreliableOnCongestion;
    private readonly TimeSpan _resumeTimeout;
    private readonly TimeSpan _idleKeepaliveInterval;
    private readonly TimeSpan _idleWatchdogTimeout;
    private readonly TimeSpan _welcomeTimeout;
    private readonly long _unreliableTtlMs;
    private readonly TimeSpan[] _reconnectBackoff;
    private readonly IBridgeLogger _logger;

    private readonly ReplayBuffer _replayBuf;
    private readonly DroppableUnreliableQueue _unreliableQueue = new(16);
    private readonly SemaphoreSlim _writeSignal = new(0, 1);
    private int _signalPending;

    private readonly object _lifecycleLock = new();
    private readonly object _activeConnLock = new();
    private CancellationTokenSource? _cts;
    private CancellationTokenSource? _activeConnCts;
    private Task? _udpTask;
    private Task? _wsSupervisorTask;
    private UdpClient? _udp;
    private volatile IPEndPoint? _gameEndpoint;
    private int _state = (int)BridgeState.Stopped;
    private int _wsAttached;
    private int _closingGracefully;
    private int _remoteClosed;
    private int _closeReason;
    private string? _closeDetail;
    private int _disposing;
    private int _signalDisposed;
    private int _networkChangeSubscribed;
    private long _lastNetworkChangeTicks;
    private long _lastErrorPermanent;
    private long _lastLoggedEvicted;
    private long _sendInFlightSinceTicks;

    internal Func<ReadOnlyMemory<byte>, CancellationToken, ValueTask<UdpDeliveryResult>>? SendToGameOverrideForTesting { get; set; }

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
        int idleKeepaliveSeconds = 2,
        int idleWatchdogSeconds = 6,
        IBridgeLogger? logger = null,
        TimeSpan[]? reconnectBackoffOverride = null,
        int replayMaxFrames = 1024,
        int replayMaxBytes = 512 * 1024,
        int unreliableTtlMs = 200)
    {
        _route = route ?? throw new ArgumentNullException(nameof(route));
        _relayToken = relayToken ?? string.Empty;
        _dropUnreliableOnCongestion = dropUnreliableOnCongestion;
        _resumeTimeout = TimeSpan.FromSeconds(Math.Clamp(resumeTimeoutSeconds, 1, 120));
        _idleKeepaliveInterval = TimeSpan.FromSeconds(Math.Clamp(idleKeepaliveSeconds, 1, 30));
        _idleWatchdogTimeout = TimeSpan.FromSeconds(Math.Clamp(idleWatchdogSeconds, 2, 60));
        _welcomeTimeout = TimeSpan.FromSeconds(3);
        _unreliableTtlMs = Math.Max(0, unreliableTtlMs);
        _reconnectBackoff = (reconnectBackoffOverride is { Length: > 0 }) ? reconnectBackoffOverride : DefaultReconnectBackoff;
        _logger = logger ?? NullBridgeLogger.Instance;
        _replayBuf = new ReplayBuffer(replayMaxFrames, replayMaxBytes);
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
        _replayBuf.Count,
        _replayBuf.EvictedCount);

    public void Start()
    {
        lock (_lifecycleLock)
        {
            if (Volatile.Read(ref _disposing) != 0)
                throw new ObjectDisposedException(nameof(LocalUdpWssBridge));

            StopLocked(sendClose: true);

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
            Volatile.Write(ref _remoteClosed, 0);
            Volatile.Write(ref _closeReason, TunnelProtocol.CloseReasonNormal);
            Volatile.Write(ref _closeDetail, null);
            Interlocked.Exchange(ref _lastErrorPermanent, 0);
            Interlocked.Exchange(ref _lastLoggedEvicted, 0);
            Interlocked.Exchange(ref _sendInFlightSinceTicks, 0);
            Interlocked.Exchange(ref _sentSequenced, 0);
            Interlocked.Exchange(ref _sentUnreliable, 0);
            Interlocked.Exchange(ref _droppedUnreliable, 0);
            Interlocked.Exchange(ref _receivedSequenced, 0);
            Interlocked.Exchange(ref _receivedUnreliable, 0);
            Interlocked.Exchange(ref _lastNetworkChangeTicks, 0);
            Volatile.Write(ref _reconnectCount, 0);
            _gameEndpoint = null;

            SubscribeNetworkAddressChanged();

            _udp = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
            ConfigureUdpSocket(_udp.Client);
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
        {
            UnsubscribeNetworkAddressChanged();
            return;
        }

        UnsubscribeNetworkAddressChanged();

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
        Volatile.Write(ref _remoteClosed, 0);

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

    private static void ConfigureUdpSocket(Socket socket)
    {
        if (OperatingSystem.IsWindows())
        {
            try
            {
                socket.IOControl((IOControlCode)SioUdpConnReset, new byte[] { 0, 0, 0, 0 }, null);
            }
            catch
            {
                // Ignore if platform/driver rejects SIO_UDP_CONNRESET.
            }
        }

        try { socket.ReceiveBufferSize = UdpSocketBufferBytes; } catch { }
        try { socket.SendBufferSize = UdpSocketBufferBytes; } catch { }
    }

    private async Task UdpReceiveLoopAsync(UdpClient udp, CancellationToken ct)
    {
        var socket = udp.Client;
        var recvBuf = new byte[TunnelProtocol.MaxUdpPayloadSize + 1];
        EndPoint anyLoopbackEp = new IPEndPoint(IPAddress.Loopback, 0);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                SocketReceiveFromResult result;
                try
                {
                    result = await socket.ReceiveFromAsync(recvBuf, SocketFlags.None, anyLoopbackEp, ct).ConfigureAwait(false);
                }
                catch (SocketException se) when (se.SocketErrorCode == SocketError.ConnectionReset)
                {
                    // Windows loopback ICMP Port Unreachable must never kill the forwarding loop.
                    continue;
                }
                catch (SocketException se) when (se.SocketErrorCode == SocketError.MessageSize)
                {
                    _logger.Warn("[AUProxy] Dropped oversized local UDP datagram (SocketError.MessageSize).");
                    continue;
                }

                if (result.RemoteEndPoint is not IPEndPoint remoteIp || !remoteIp.Address.Equals(IPAddress.Loopback))
                    continue;

                var received = result.ReceivedBytes;
                if (received <= 0)
                    continue;

                if (received > TunnelProtocol.MaxUdpPayloadSize)
                {
                    _logger.Warn($"[AUProxy] Dropped oversized local UDP packet ({received} bytes).");
                    continue;
                }

                var currentEp = _gameEndpoint;
                if (currentEp == null || !currentEp.Equals(remoteIp))
                    _gameEndpoint = remoteIp;

                var payloadSpan = recvBuf.AsSpan(0, received);

                if (_dropUnreliableOnCongestion && TunnelProtocol.IsHazelUnreliable(payloadSpan))
                {
                    if (Volatile.Read(ref _wsAttached) == 0 ||
                        _replayBuf.IsCongested(CongestionMinFrames, CongestionMinBytes, CongestionMinAgeMs))
                    {
                        Interlocked.Increment(ref _droppedUnreliable);
                        continue;
                    }
                    _unreliableQueue.EnqueuePooled(payloadSpan);
                    SignalWriter();
                    continue;
                }

                // Sequenced packet: always retain in replay buffer (survives WS reconnects).
                _replayBuf.Push(payloadSpan);
                var evicted = _replayBuf.EvictedCount;
                var lastLogged = Interlocked.Read(ref _lastLoggedEvicted);
                if (evicted > lastLogged && (lastLogged == 0 || evicted - lastLogged >= 64))
                {
                    if (Interlocked.CompareExchange(ref _lastLoggedEvicted, evicted, lastLogged) == lastLogged)
                        _logger.Warn($"[AUProxy] Outbound replay buffer overflow: evicted={evicted} (reliable frames may be lost on reconnect).");
                }
                SignalWriter();
            }
        }
        catch (OperationCanceledException) { }
        catch (ObjectDisposedException) { }
        catch (SocketException ex)
        {
            if (!ct.IsCancellationRequested)
            {
                _logger.Error($"[AUProxy] UDP receive loop terminated unexpectedly: {FormatExceptionChain(ex)}");
                SetState(BridgeState.Failed);
                try { _cts?.Cancel(); } catch { }
            }
        }
        catch (Exception ex)
        {
            if (!ct.IsCancellationRequested)
            {
                _logger.Error($"[AUProxy] UDP receive loop terminated unexpectedly: {FormatExceptionChain(ex)}");
                SetState(BridgeState.Failed);
                try { _cts?.Cancel(); } catch { }
            }
        }
    }

    private async Task WsConnectionSupervisorAsync(CancellationToken ct)
    {
        var attempt = 0;
        var everConnected = false;
        long? disconnectedSinceTicks = null;
        uint lastSeqGapAt = 0;
        var consecutiveSeqGaps = 0;
        var resumeTimeoutMs = (long)_resumeTimeout.TotalMilliseconds;
        var stableConnectionThresholdMs = Math.Min(5000L, Math.Max(500L, resumeTimeoutMs / 2));

        while (!ct.IsCancellationRequested &&
               Volatile.Read(ref _closingGracefully) == 0 &&
               Volatile.Read(ref _remoteClosed) == 0)
        {
            if (everConnected)
            {
                disconnectedSinceTicks ??= Environment.TickCount64;
                if (Environment.TickCount64 - disconnectedSinceTicks.Value >= resumeTimeoutMs)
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
            var uri = ProxyConfigModel.BuildTunnelUri(_route, SessionId, lastAck, resume: everConnected);
            var endpoint = uri.GetLeftPart(UriPartial.Path);
            if (uri.IsLoopback)
                ws.Options.Proxy = null;

            var connectedThisAttempt = false;
            long connectedAtTicks = 0;
            var seqDeliveredThisConn = 0;
            var postWelcomeActivity = 0;
            try
            {
                var connectTimeoutSec = everConnected
                    ? Math.Clamp(_resumeTimeout.TotalSeconds, 1.5, 3)
                    : Math.Clamp(_resumeTimeout.TotalSeconds, 2, 5);
                if (disconnectedSinceTicks.HasValue)
                {
                    var remainingSec = (resumeTimeoutMs - (Environment.TickCount64 - disconnectedSinceTicks.Value)) / 1000.0;
                    if (remainingSec <= 0)
                    {
                        _logger.Warn($"[AUProxy] Resume timeout ({_resumeTimeout.TotalSeconds:0}s) reached before reconnect attempt.");
                        SetState(BridgeState.Failed);
                        break;
                    }
                    connectTimeoutSec = Math.Min(connectTimeoutSec, Math.Max(0.5, remainingSec));
                }

                using var connectTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                connectTimeoutCts.CancelAfter(TimeSpan.FromSeconds(connectTimeoutSec));
                try
                {
                    await ws.ConnectAsync(uri, connectTimeoutCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested && connectTimeoutCts.IsCancellationRequested)
                {
                    throw new TimeoutException($"WSS connect timed out after {connectTimeoutSec:0.##}s (endpoint={endpoint})");
                }

                var recvBuf = new byte[TunnelProtocol.MaxWsFrameSize + 1];
                var sendBuf = new byte[TunnelProtocol.MaxWsFrameSize];
                var pending = new List<ReplayItem>(16);

                var welcome = await ReceiveWelcomeAsync(ws, recvBuf, ct).ConfigureAwait(false);
                if (welcome == null)
                    throw new IOException("Server closed connection before sending WELCOME.");

                if (welcome.Value.Type == FrameType.Close)
                {
                    var detail = welcome.Value.Payload.IsEmpty ? string.Empty : Encoding.UTF8.GetString(welcome.Value.Payload.Span);
                    if (welcome.Value.Reason == TunnelProtocol.CloseReasonServerShutdown)
                        _logger.Warn($"[AUProxy] Server is shutting down/restarting (CLOSE reason=4, detail={detail}).");
                    else
                        _logger.Error($"[AUProxy] Server rejected session/resume with CLOSE (reason={welcome.Value.Reason}, detail={detail}).");
                    Volatile.Write(ref _remoteClosed, 1);
                    _replayBuf.Clear();
                    _unreliableQueue.Clear();
                    SetState(welcome.Value.Reason == TunnelProtocol.CloseReasonNormal ? BridgeState.Stopped : BridgeState.Failed);
                    break;
                }

                var isResumed = (welcome.Value.Flags & TunnelProtocol.WelcomeFlagResumed) != 0;
                if (everConnected && !isResumed)
                {
                    // Server restarted or grace period expired; UDP source port changed so old game session cannot resume.
                    _logger.Error("[AUProxy] Server started a fresh session on reconnect (grace expired or server restarted); original UDP session cannot be resumed.");
                    Volatile.Write(ref _closingGracefully, 1);
                    await SendCloseBestEffortAsync(ws, sendBuf).ConfigureAwait(false);
                    _replayBuf.Clear();
                    _unreliableQueue.Clear();
                    SetState(BridgeState.Failed);
                    break;
                }

                var peerLastSeq = welcome.Value.Ack;
                if (isResumed)
                {
                    if (!_replayBuf.TryAcknowledge(peerLastSeq, out var maxEvicted))
                    {
                        _logger.Error($"[AUProxy] Client outbound replay buffer overflow on resume (peer_last_seq={peerLastSeq}, max_evicted={maxEvicted}); closing session.");
                        Volatile.Write(ref _closingGracefully, 1);
                        await SendCloseBestEffortAsync(ws, sendBuf, TunnelProtocol.CloseReasonResumeIncomplete, "client replay buffer overflow").ConfigureAwait(false);
                        _replayBuf.Clear();
                        _unreliableQueue.Clear();
                        SetState(BridgeState.Failed);
                        break;
                    }
                }
                else
                {
                    if (_replayBuf.HasEvictedAfter(peerLastSeq))
                    {
                        var maxEvicted = _replayBuf.MaxEvictedSeq;
                        _logger.Error($"[AUProxy] Client outbound replay buffer overflow before connect (peer_last_seq={peerLastSeq}, max_evicted={maxEvicted}); closing session.");
                        Volatile.Write(ref _closingGracefully, 1);
                        await SendCloseBestEffortAsync(ws, sendBuf, TunnelProtocol.CloseReasonResumeIncomplete, "client replay buffer overflow").ConfigureAwait(false);
                        _replayBuf.Clear();
                        _unreliableQueue.Clear();
                        SetState(BridgeState.Failed);
                        break;
                    }
                    // Fresh server-side session starts sequence numbers from 1.
                    Interlocked.Exchange(ref _s2cLastSeqLong, 0);
                    _replayBuf.Acknowledge(peerLastSeq);
                }
                Volatile.Write(ref _sentCursor, peerLastSeq);
                Volatile.Write(ref _needsAck, 0);
                Volatile.Write(ref _unackedS2C, 0);

                if (everConnected)
                    Interlocked.Increment(ref _reconnectCount);

                everConnected = true;
                connectedThisAttempt = true;
                connectedAtTicks = Environment.TickCount64;

                Volatile.Write(ref _wsAttached, 1);
                Interlocked.Exchange(ref _sendInFlightSinceTicks, 0);
                SetState(BridgeState.Connected);
                SignalWriter();

                _logger.Info($"[AUProxy] WSS {(isResumed ? "resumed" : "connected")}: sid={SessionId[..8]} node={_route.Node} peer_last_seq={peerLastSeq} local_last_ack={lastAck}");

                using var connCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                lock (_activeConnLock)
                    _activeConnCts = connCts;

                var lastActivityTicks = Environment.TickCount64;
                var seqGapDetected = 0;

                try
                {
                    var sendTask = WsSendLoopAsync(ws, sendBuf, pending, connCts.Token);
                    var recvTask = WsReceiveLoopAsync(
                        ws,
                        recvBuf,
                        () => Interlocked.Exchange(ref lastActivityTicks, Environment.TickCount64),
                        () => Volatile.Write(ref postWelcomeActivity, 1),
                        () => Interlocked.Exchange(ref seqGapDetected, 1),
                        () =>
                        {
                            Volatile.Write(ref seqDeliveredThisConn, 1);
                            Volatile.Write(ref postWelcomeActivity, 1);
                            Volatile.Write(ref lastSeqGapAt, 0);
                            Volatile.Write(ref consecutiveSeqGaps, 0);
                        },
                        connCts.Token);
                    var watchdogTask = IdleWatchdogLoopAsync(() => Interlocked.Read(ref lastActivityTicks), connCts.Token);

                    var finished = await Task.WhenAny(sendTask, recvTask, watchdogTask).ConfigureAwait(false);

                    if (!ct.IsCancellationRequested &&
                        Volatile.Read(ref _closingGracefully) == 0 &&
                        Volatile.Read(ref _remoteClosed) == 0)
                    {
                        var source = finished == sendTask ? "send loop" : finished == recvTask ? "receive loop" : "idle watchdog";
                        if (finished.IsFaulted && finished.Exception != null)
                        {
                            _logger.Warn($"[AUProxy] Active WSS {source} faulted: {FormatExceptionChain(finished.Exception)}");
                        }
                        else if (finished == recvTask && ws.CloseStatus.HasValue)
                        {
                            _logger.Warn($"[AUProxy] Active WSS closed by remote: CloseStatus={ws.CloseStatus} Description={ws.CloseStatusDescription}");
                        }
                        else if (finished == recvTask)
                        {
                            _logger.Warn("[AUProxy] Active WSS receive loop ended; reconnecting...");
                        }
                    }

                    Volatile.Write(ref _wsAttached, 0);
                    Interlocked.Exchange(ref _sendInFlightSinceTicks, 0);
                    _unreliableQueue.Clear();
                    connCts.Cancel();

                    try { await Task.WhenAll(sendTask, recvTask, watchdogTask).ConfigureAwait(false); }
                    catch (OperationCanceledException) { }
                    catch { }
                }
                finally
                {
                    lock (_activeConnLock)
                    {
                        if (ReferenceEquals(_activeConnCts, connCts))
                            _activeConnCts = null;
                    }
                }

                if (!ct.IsCancellationRequested &&
                    Volatile.Read(ref _closingGracefully) == 0 &&
                    Volatile.Read(ref _remoteClosed) == 0 &&
                    Volatile.Read(ref seqGapDetected) == 1)
                {
                    var gapSeq = (uint)Interlocked.Read(ref _s2cLastSeqLong);
                    if (consecutiveSeqGaps > 0 && lastSeqGapAt == gapSeq)
                        consecutiveSeqGaps++;
                    else
                    {
                        lastSeqGapAt = gapSeq;
                        consecutiveSeqGaps = 1;
                    }

                    if (consecutiveSeqGaps >= 2)
                    {
                        _logger.Error($"[AUProxy] Persistent s2c sequence gap at last_seq={gapSeq}; closing session.");
                        Volatile.Write(ref _closingGracefully, 1);
                        await SendCloseBestEffortAsync(ws, sendBuf, TunnelProtocol.CloseReasonResumeIncomplete, "persistent s2c sequence gap").ConfigureAwait(false);
                        _replayBuf.Clear();
                        _unreliableQueue.Clear();
                        SetState(BridgeState.Failed);
                        break;
                    }
                }

                if (Volatile.Read(ref _remoteClosed) == 1 || Volatile.Read(ref _closingGracefully) == 1 || ct.IsCancellationRequested)
                {
                    if (Volatile.Read(ref _remoteClosed) == 1 || State == BridgeState.Failed)
                    {
                        _replayBuf.Clear();
                        _unreliableQueue.Clear();
                    }
                    break;
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                Volatile.Write(ref _wsAttached, 0);
                _unreliableQueue.Clear();

                if (IsPermanentHandshakeError(ex, isReconnect: everConnected))
                {
                    Interlocked.Exchange(ref _lastErrorPermanent, 1);
                    _logger.Error($"[AUProxy] Permanent WSS handshake error (endpoint={endpoint}, attempt={attempt + 1}): {FormatExceptionChain(ex)}");
                    SetState(BridgeState.Failed);
                    break;
                }

                _logger.Warn($"[AUProxy] WSS {(everConnected ? "reconnect" : "connect")} attempt #{attempt + 1} failed (endpoint={endpoint}): {FormatExceptionChain(ex)}");

                // Before initial connection succeeds, still retry up to _resumeTimeout so transient hiccups recover.
                disconnectedSinceTicks ??= Environment.TickCount64;
                if (Environment.TickCount64 - disconnectedSinceTicks.Value >= resumeTimeoutMs)
                {
                    _logger.Error($"[AUProxy] Unable to connect within {_resumeTimeout.TotalSeconds:0}s; stopping bridge.");
                    SetState(BridgeState.Failed);
                    break;
                }
            }

            if (Volatile.Read(ref _closingGracefully) == 1 ||
                Volatile.Read(ref _remoteClosed) == 1 ||
                ct.IsCancellationRequested)
                break;

            var nowTicks = Environment.TickCount64;
            var stabilized = connectedThisAttempt &&
                (Volatile.Read(ref seqDeliveredThisConn) != 0 ||
                 (Volatile.Read(ref postWelcomeActivity) != 0 &&
                  nowTicks - connectedAtTicks >= stableConnectionThresholdMs));

            TimeSpan delay;
            if (stabilized)
            {
                attempt = 0;
                disconnectedSinceTicks = nowTicks;
                delay = _reconnectBackoff[0];
            }
            else
            {
                disconnectedSinceTicks ??= nowTicks;
                delay = _reconnectBackoff[Math.Min(attempt, _reconnectBackoff.Length - 1)];
                attempt++;
            }

            if (disconnectedSinceTicks.HasValue)
            {
                var remainingMs = resumeTimeoutMs - (nowTicks - disconnectedSinceTicks.Value);
                if (remainingMs <= 0)
                {
                    _logger.Warn($"[AUProxy] Resume timeout ({_resumeTimeout.TotalSeconds:0}s) reached; stopping bridge.");
                    SetState(BridgeState.Failed);
                    break;
                }
                var remaining = TimeSpan.FromMilliseconds(remainingMs);
                if (delay > remaining)
                    delay = remaining;
            }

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

    private async Task<TunnelFrameSlice?> ReceiveWelcomeAsync(ClientWebSocket ws, byte[] recvBuf, CancellationToken ct)
    {
        using var welcomeCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        welcomeCts.CancelAfter(_welcomeTimeout);

        var len = await ReceiveCompleteBinaryMessageAsync(ws, recvBuf, welcomeCts.Token).ConfigureAwait(false);
        if (len < 0)
            return null;

        var frame = TunnelProtocol.DecodeSlice(recvBuf.AsMemory(0, len));
        if (frame.Type != FrameType.Welcome && frame.Type != FrameType.Close)
            throw new InvalidDataException($"Expected WELCOME frame, got {frame.Type}.");

        return frame;
    }

    private async Task SendFrameWithTrackingAsync(ClientWebSocket ws, byte[] sendBuf, int len, CancellationToken ct)
    {
        Interlocked.Exchange(ref _sendInFlightSinceTicks, Environment.TickCount64);
        try
        {
            await ws.SendAsync(sendBuf.AsMemory(0, len), WebSocketMessageType.Binary, true, ct).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Exchange(ref _sendInFlightSinceTicks, 0);
        }
    }

    private async Task WsSendLoopAsync(ClientWebSocket ws, byte[] sendBuf, List<ReplayItem> pending, CancellationToken ct)
    {
        var lastSendTicks = Environment.TickCount64;
        var keepaliveTickMs = Math.Max(250, (int)(_idleKeepaliveInterval.TotalMilliseconds / 2));
        using var keepaliveTimer = new Timer(_ =>
        {
            if (!ct.IsCancellationRequested)
                SignalWriter();
        }, null, keepaliveTickMs, keepaliveTickMs);

        while (!ct.IsCancellationRequested && ws.State == WebSocketState.Open)
        {
            if (Volatile.Read(ref _closingGracefully) == 1)
            {
                await SendCloseBestEffortAsync(
                    ws,
                    sendBuf,
                    (byte)Volatile.Read(ref _closeReason),
                    Volatile.Read(ref _closeDetail)).ConfigureAwait(false);
                return;
            }

            // 1. Always prioritize sequenced frames (including replays on resume).
            var cursor = Volatile.Read(ref _sentCursor);
            if (!_replayBuf.TryGetFramesAfter(cursor, pending, out var count, out var maxEvicted))
            {
                _logger.Error($"[AUProxy] Outbound replay buffer overflow while connected (sent_cursor={cursor}, max_evicted={maxEvicted}); closing session.");
                Volatile.Write(ref _closeReason, TunnelProtocol.CloseReasonResumeIncomplete);
                Volatile.Write(ref _closeDetail, "client replay buffer overflow");
                Volatile.Write(ref _closingGracefully, 1);
                await SendCloseBestEffortAsync(ws, sendBuf, TunnelProtocol.CloseReasonResumeIncomplete, "client replay buffer overflow").ConfigureAwait(false);
                SetState(BridgeState.Failed);
                return;
            }
            if (count > 0)
            {
                for (var i = 0; i < count; i++)
                {
                    if (ct.IsCancellationRequested || Volatile.Read(ref _closingGracefully) == 1)
                        break;

                    var item = pending[i];
                    var ack = TakeAckState();
                    var len = TunnelProtocol.EncodeTo(sendBuf, FrameType.DataSequenced, item.Seq, ack, 0, 0, item.Payload);
                    await SendFrameWithTrackingAsync(ws, sendBuf, len, ct).ConfigureAwait(false);
                    Volatile.Write(ref _sentCursor, item.Seq);
                    Interlocked.Increment(ref _sentSequenced);
                    lastSendTicks = Environment.TickCount64;
                }
                pending.Clear();
                continue;
            }

            // 2. Forward fresh unreliable 0x00 packets before standalone ACK so the ACK is piggybacked.
            if (_unreliableQueue.TryDequeuePooledFresh(_unreliableTtlMs, out var unrelBuf, out var unrelLen, out var pooled, out _) && unrelBuf != null)
            {
                int frameLen;
                try
                {
                    var ack = TakeAckState();
                    frameLen = TunnelProtocol.EncodeTo(sendBuf, FrameType.DataUnreliable, 0, ack, 0, 0, unrelBuf.AsSpan(0, unrelLen));
                }
                finally
                {
                    if (pooled)
                        ArrayPool<byte>.Shared.Return(unrelBuf);
                }

                await SendFrameWithTrackingAsync(ws, sendBuf, frameLen, ct).ConfigureAwait(false);
                Interlocked.Increment(ref _sentUnreliable);
                lastSendTicks = Environment.TickCount64;
                continue;
            }

            // 3. Emit standalone ACK when batch threshold reached or idle interval elapsed.
            var elapsedMs = Environment.TickCount64 - lastSendTicks;
            if (ConsumeNeedsAck() || elapsedMs >= (long)_idleKeepaliveInterval.TotalMilliseconds)
            {
                var ack = TakeAckState();
                var ackLen = TunnelProtocol.EncodeTo(sendBuf, FrameType.Ack, 0, ack, 0, 0, ReadOnlySpan<byte>.Empty);
                await SendFrameWithTrackingAsync(ws, sendBuf, ackLen, ct).ConfigureAwait(false);
                lastSendTicks = Environment.TickCount64;
                continue;
            }

            // 4. Wait until signaled by inbound UDP, ACK threshold, close request, or reusable keepalive timer.
            try
            {
                await _writeSignal.WaitAsync(ct).ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                return;
            }
            Volatile.Write(ref _signalPending, 0);
        }
    }

    private async Task WsReceiveLoopAsync(
        ClientWebSocket ws,
        byte[] recvBuf,
        Action markActivity,
        Action onPostWelcomeFrame,
        Action onSeqGap,
        Action onSeqDelivered,
        CancellationToken ct)
    {
        while (!ct.IsCancellationRequested && ws.State == WebSocketState.Open)
        {
            var len = await ReceiveCompleteBinaryMessageAsync(ws, recvBuf, ct, markActivity).ConfigureAwait(false);
            if (len < 0)
                return;

            var frame = TunnelProtocol.DecodeSlice(recvBuf.AsMemory(0, len));
            switch (frame.Type)
            {
                case FrameType.DataSequenced:
                    _replayBuf.Acknowledge(frame.Ack);
                    var currentS2C = (uint)Interlocked.Read(ref _s2cLastSeqLong);
                    if (frame.Seq <= currentS2C)
                    {
                        onPostWelcomeFrame();
                        Volatile.Write(ref _needsAck, 1);
                        SignalWriter();
                        break;
                    }
                    var expectedSeq = NextSeq(currentS2C);
                    if (frame.Seq != expectedSeq)
                    {
                        _logger.Warn($"[AUProxy] Detected s2c sequence gap (expected={expectedSeq}, got={frame.Seq}); reconnecting to replay.");
                        onSeqGap();
                        return;
                    }
                    // Deliver to local game UDP socket BEFORE advancing s2cLastSeq / ACK.
                    var seqDelivery = await SendToGameAsync(frame.Payload, ct).ConfigureAwait(false);
                    if (seqDelivery == UdpDeliveryResult.Delivered)
                    {
                        CommitServerSeq(frame.Seq);
                        Interlocked.Increment(ref _receivedSequenced);
                        onSeqDelivered();
                    }
                    else if (!ct.IsCancellationRequested)
                    {
                        if (seqDelivery == UdpDeliveryResult.NoGameEndpoint)
                            _logger.Warn($"[AUProxy] No local game UDP endpoint for sequenced frame seq={frame.Seq}; reconnecting to replay.");
                        return;
                    }
                    break;

                case FrameType.DataUnreliable:
                    _replayBuf.Acknowledge(frame.Ack);
                    var unrelDelivery = await SendToGameAsync(frame.Payload, ct).ConfigureAwait(false);
                    if (unrelDelivery == UdpDeliveryResult.Delivered)
                    {
                        Interlocked.Increment(ref _receivedUnreliable);
                        onPostWelcomeFrame();
                    }
                    else if (unrelDelivery == UdpDeliveryResult.NoGameEndpoint)
                    {
                        Interlocked.Increment(ref _droppedUnreliable);
                    }
                    else if (unrelDelivery == UdpDeliveryResult.Failed && !ct.IsCancellationRequested)
                    {
                        return;
                    }
                    break;

                case FrameType.Ack:
                    _replayBuf.Acknowledge(frame.Ack);
                    onPostWelcomeFrame();
                    break;

                case FrameType.Close:
                    if (frame.Reason == TunnelProtocol.CloseReasonNormal)
                        _logger.Info("[AUProxy] Server sent normal CLOSE frame (reason=0).");
                    else if (frame.Reason == TunnelProtocol.CloseReasonServerShutdown)
                        _logger.Warn("[AUProxy] Server is shutting down or restarting (CLOSE reason=4).");
                    else
                        _logger.Warn($"[AUProxy] Server sent CLOSE frame (reason={frame.Reason}).");
                    Volatile.Write(ref _remoteClosed, 1);
                    SetState(frame.Reason == TunnelProtocol.CloseReasonNormal ? BridgeState.Stopped : BridgeState.Failed);
                    return;
            }
        }
    }

    private async Task IdleWatchdogLoopAsync(Func<long> getLastActivityTicks, CancellationToken ct)
    {
        var checkInterval = TimeSpan.FromMilliseconds(Math.Min(1000, Math.Max(200, _idleWatchdogTimeout.TotalMilliseconds / 4)));
        var writeStallMs = Math.Min(3000L, Math.Max(1500L, (long)_idleWatchdogTimeout.TotalMilliseconds));
        while (!ct.IsCancellationRequested)
        {
            await Task.Delay(checkInterval, ct).ConfigureAwait(false);
            var sendStarted = Volatile.Read(ref _sendInFlightSinceTicks);
            if (sendStarted != 0)
            {
                var sendElapsed = Environment.TickCount64 - sendStarted;
                if (sendElapsed >= writeStallMs)
                {
                    _logger.Warn($"[AUProxy] WSS send stalled for {sendElapsed}ms; reconnecting...");
                    return;
                }
            }
            var idleMs = Environment.TickCount64 - getLastActivityTicks();
            if (idleMs >= (long)_idleWatchdogTimeout.TotalMilliseconds)
            {
                _logger.Warn($"[AUProxy] WSS idle watchdog expired after {idleMs}ms; reconnecting...");
                return;
            }
        }
    }

    private static async ValueTask<int> ReceiveCompleteBinaryMessageAsync(
        ClientWebSocket ws,
        byte[] buffer,
        CancellationToken ct,
        Action? onActivity = null)
    {
        while (true)
        {
            var total = 0;
            ValueWebSocketReceiveResult result;
            do
            {
                result = await ws.ReceiveAsync(buffer.AsMemory(total, buffer.Length - total), ct).ConfigureAwait(false);
                onActivity?.Invoke();

                if (result.MessageType == WebSocketMessageType.Close)
                    return -1;

                total += result.Count;
                if (total > TunnelProtocol.MaxWsFrameSize)
                    throw new InvalidDataException($"WebSocket frame exceeded {TunnelProtocol.MaxWsFrameSize} bytes.");
            } while (!result.EndOfMessage);

            if (result.MessageType == WebSocketMessageType.Binary && total > 0)
                return total;
        }
    }

    private async ValueTask<UdpDeliveryResult> SendToGameAsync(ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        if (payload.IsEmpty)
            return UdpDeliveryResult.Delivered;

        var testOverride = SendToGameOverrideForTesting;
        if (testOverride != null)
            return await testOverride(payload, ct).ConfigureAwait(false);

        var udp = _udp;
        if (udp == null)
            return UdpDeliveryResult.Failed;

        var ep = _gameEndpoint;
        if (ep == null)
            return UdpDeliveryResult.NoGameEndpoint;

        try
        {
            await udp.Client.SendToAsync(payload, SocketFlags.None, ep, ct).ConfigureAwait(false);
            return UdpDeliveryResult.Delivered;
        }
        catch (OperationCanceledException)
        {
            return UdpDeliveryResult.Failed;
        }
        catch (ObjectDisposedException)
        {
            return UdpDeliveryResult.Failed;
        }
        catch (SocketException ex)
        {
            _logger.Warn($"[AUProxy] Failed to deliver packet to local game UDP socket: {FormatExceptionChain(ex)}");
            return UdpDeliveryResult.Failed;
        }
    }

    private async Task SendCloseBestEffortAsync(
        ClientWebSocket ws,
        byte[] sendBuf,
        byte reason = TunnelProtocol.CloseReasonNormal,
        string? detail = null)
    {
        try
        {
            using var closeCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));
            ReadOnlySpan<byte> payload = ReadOnlySpan<byte>.Empty;
            if (!string.IsNullOrEmpty(detail))
            {
                var maxPayload = TunnelProtocol.MaxWsFrameSize - TunnelProtocol.HeaderLenClose;
                var detailBytes = Encoding.UTF8.GetBytes(detail);
                payload = detailBytes.Length > maxPayload ? detailBytes.AsSpan(0, maxPayload) : detailBytes;
            }
            var len = TunnelProtocol.EncodeTo(sendBuf, FrameType.Close, 0, 0, 0, reason, payload);
            await ws.SendAsync(sendBuf.AsMemory(0, len), WebSocketMessageType.Binary, true, closeCts.Token).ConfigureAwait(false);
            await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "client stop", closeCts.Token).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort close notification.
        }
    }

    private static uint NextSeq(uint cur) => cur == uint.MaxValue ? 1u : cur + 1u;

    private void CommitServerSeq(uint seq)
    {
        var current = (uint)Interlocked.Read(ref _s2cLastSeqLong);
        if (seq <= current)
            return;
        Interlocked.Exchange(ref _s2cLastSeqLong, seq);
        if (Interlocked.Increment(ref _unackedS2C) >= AckBatchThreshold)
        {
            Volatile.Write(ref _needsAck, 1);
            SignalWriter();
        }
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
        if (Volatile.Read(ref _signalDisposed) != 0)
            return;
        if (Interlocked.CompareExchange(ref _signalPending, 1, 0) == 0)
        {
            try { _writeSignal.Release(); }
            catch (SemaphoreFullException) { }
            catch (ObjectDisposedException) { }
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

    private void SubscribeNetworkAddressChanged()
    {
        if (Interlocked.Exchange(ref _networkChangeSubscribed, 1) != 0)
            return;
        try
        {
            NetworkChange.NetworkAddressChanged += OnNetworkAddressChanged;
        }
        catch (Exception ex)
        {
            Volatile.Write(ref _networkChangeSubscribed, 0);
            _logger.Warn($"[AUProxy] NetworkAddressChanged unavailable on this runtime (falling back to watchdog): {ex.Message}");
        }
    }

    private void UnsubscribeNetworkAddressChanged()
    {
        if (Interlocked.Exchange(ref _networkChangeSubscribed, 0) == 0)
            return;
        try
        {
            NetworkChange.NetworkAddressChanged -= OnNetworkAddressChanged;
        }
        catch
        {
            // Ignore platform/disposal cleanup errors.
        }
    }

    private void OnNetworkAddressChanged(object? sender, EventArgs e)
        => HandleNetworkAddressChanged(bypassDebounce: false);

    internal void TriggerNetworkAddressChangedForTesting()
        => HandleNetworkAddressChanged(bypassDebounce: true);

    private void HandleNetworkAddressChanged(bool bypassDebounce)
    {
        if (Volatile.Read(ref _wsAttached) == 0 ||
            Volatile.Read(ref _closingGracefully) != 0 ||
            Volatile.Read(ref _remoteClosed) != 0)
        {
            return;
        }

        var now = Environment.TickCount64;
        if (!bypassDebounce)
        {
            var prev = Interlocked.Read(ref _lastNetworkChangeTicks);
            if (prev != 0 && now - prev < NetworkChangeDebounceMs)
                return;
        }
        Interlocked.Exchange(ref _lastNetworkChangeTicks, now);

        _logger.Info("[AUProxy] Network address change detected; reconnecting tunnel immediately...");
        lock (_activeConnLock)
        {
            try { _activeConnCts?.Cancel(); }
            catch (ObjectDisposedException) { }
        }
    }

    internal static bool IsPermanentHandshakeError(Exception ex, bool isReconnect = false)
    {
        var visited = new HashSet<Exception>();
        return ContainsPermanentHandshakeError(ex, isReconnect, visited);
    }

    private static bool ContainsPermanentHandshakeError(Exception ex, bool isReconnect, HashSet<Exception> visited)
    {
        if (!visited.Add(ex))
            return false;

        if (ex is AggregateException agg)
        {
            foreach (var inner in agg.Flatten().InnerExceptions)
            {
                if (ContainsPermanentHandshakeError(inner, isReconnect, visited))
                    return true;
            }
            return false;
        }

        if (ex is HttpRequestException hre)
        {
            if (hre.StatusCode is HttpStatusCode.BadRequest or HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden or HttpStatusCode.Gone)
                return true;
            if (isReconnect && hre.StatusCode == HttpStatusCode.ServiceUnavailable)
                return true;
        }

        var msg = ex.Message ?? string.Empty;
        if (ex is WebSocketException wse && wse.WebSocketErrorCode == WebSocketError.NotAWebSocket)
        {
            if (ContainsStatusCodeToken(msg, "400") ||
                ContainsStatusCodeToken(msg, "401") ||
                ContainsStatusCodeToken(msg, "403") ||
                ContainsStatusCodeToken(msg, "410") ||
                (isReconnect && ContainsStatusCodeToken(msg, "503")))
            {
                return true;
            }
        }

        if (ContainsQuotedStatusCode(msg, "401") ||
            (ContainsStatusCodeToken(msg, "401") && msg.Contains("Unauthorized", StringComparison.OrdinalIgnoreCase)) ||
            ContainsQuotedStatusCode(msg, "403") ||
            (ContainsStatusCodeToken(msg, "403") && msg.Contains("Forbidden", StringComparison.OrdinalIgnoreCase)) ||
            ContainsQuotedStatusCode(msg, "400") ||
            (ContainsStatusCodeToken(msg, "400") && msg.Contains("Bad Request", StringComparison.OrdinalIgnoreCase)) ||
            ContainsQuotedStatusCode(msg, "410") ||
            (ContainsStatusCodeToken(msg, "410") && msg.Contains("Gone", StringComparison.OrdinalIgnoreCase)) ||
            (isReconnect && (ContainsQuotedStatusCode(msg, "503") ||
                (ContainsStatusCodeToken(msg, "503") && msg.Contains("Service Unavailable", StringComparison.OrdinalIgnoreCase)))))
        {
            return true;
        }

        return ex.InnerException != null && ContainsPermanentHandshakeError(ex.InnerException, isReconnect, visited);
    }

    private static bool ContainsQuotedStatusCode(string msg, string code)
        => msg.Contains($"'{code}'", StringComparison.Ordinal) ||
           msg.Contains($"\"{code}\"", StringComparison.Ordinal) ||
           msg.Contains($"“{code}”", StringComparison.Ordinal);

    private static bool ContainsStatusCodeToken(string msg, string code)
    {
        var idx = 0;
        while ((idx = msg.IndexOf(code, idx, StringComparison.Ordinal)) >= 0)
        {
            var leftOk = idx == 0 || !IsAsciiDigit(msg[idx - 1]);
            var rightIdx = idx + code.Length;
            var rightOk = rightIdx >= msg.Length || !IsAsciiDigit(msg[rightIdx]);
            if (leftOk && rightOk)
                return true;
            idx += code.Length;
        }
        return false;
    }

    private static bool IsAsciiDigit(char c) => c >= '0' && c <= '9';

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposing, 1) != 0)
            return;
        Stop();
        Volatile.Write(ref _signalDisposed, 1);
        try { _writeSignal.Dispose(); } catch { }
    }
}
