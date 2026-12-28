using AUProxy.Core.Config;
using AUProxy.Core.Transport;

namespace AUProxy.Plugin;

/// <summary>
/// Manages the active LocalUdpWssBridge lifecycle and configuration model for the plugin.
/// </summary>
internal static class ProxySessionManager
{
    private static readonly object SyncRoot = new();
    private static ProxyConfigModel _configModel = new(string.Empty);
    private static volatile LocalUdpWssBridge? _activeBridge;
    private static IBridgeLogger _logger = NullBridgeLogger.Instance;

    public static ResolvedRoute? LastAttemptedRoute { get; private set; }
    public static string LastOriginalAddress { get; private set; } = string.Empty;
    public static ushort LastOriginalPort { get; private set; }
    public static bool LastOriginalDtls { get; private set; }

    public static ProxyConfigModel ConfigModel
    {
        get
        {
            lock (SyncRoot)
                return _configModel;
        }
    }

    public static void Initialize(IBridgeLogger logger)
    {
        lock (SyncRoot)
            _logger = logger;
        RebuildConfig();
    }

    public static void RebuildConfig()
    {
        var model = new ProxyConfigModel(
            wssUrl: AUProxyPlugin.WssUrl.Value,
            relayToken: AUProxyPlugin.RelayToken.Value,
            defaultNode: AUProxyPlugin.DefaultNode.Value,
            serverRoutesRaw: AUProxyPlugin.ServerRoutes.Value,
            targetServersRaw: AUProxyPlugin.TargetServers.Value,
            disableDtlsWhenProxied: AUProxyPlugin.DisableDtlsWhenProxied.Value,
            dropUnreliableOnCongestion: AUProxyPlugin.DropUnreliableOnCongestion.Value,
            resumeTimeoutSeconds: AUProxyPlugin.ResumeTimeoutSeconds.Value);

        lock (SyncRoot)
            _configModel = model;

        model.PrewarmDnsCache();
    }

    public static void RecordAttempt(string originalAddress, ushort originalPort, bool originalDtls, ResolvedRoute? matchedRoute)
    {
        lock (SyncRoot)
        {
            LastOriginalAddress = originalAddress;
            LastOriginalPort = originalPort;
            LastOriginalDtls = originalDtls;
            LastAttemptedRoute = matchedRoute;
        }
    }

    public static LocalUdpWssBridge StartForRoute(ResolvedRoute route)
    {
        LocalUdpWssBridge? previous;
        ProxyConfigModel model;
        IBridgeLogger logger;

        lock (SyncRoot)
        {
            previous = _activeBridge;
            _activeBridge = null;
            model = _configModel;
            logger = _logger;
        }

        if (previous != null)
            DisposeInBackground(previous, logger);

        var bridge = new LocalUdpWssBridge(
            route: route,
            relayToken: model.RelayToken,
            dropUnreliableOnCongestion: model.DropUnreliableOnCongestion,
            resumeTimeoutSeconds: model.ResumeTimeoutSeconds,
            logger: logger);

        bridge.Start();

        lock (SyncRoot)
            _activeBridge = bridge;

        return bridge;
    }

    public static void StopActive(string reason, bool synchronous = false)
    {
        LocalUdpWssBridge? bridge;
        IBridgeLogger logger;

        lock (SyncRoot)
        {
            bridge = _activeBridge;
            _activeBridge = null;
            logger = _logger;
        }

        if (bridge == null)
            return;

        logger.Info($"[AUProxy] Stopping active bridge ({reason}).");
        if (synchronous)
        {
            bridge.Dispose();
            return;
        }

        DisposeInBackground(bridge, logger);
    }

    private static void DisposeInBackground(LocalUdpWssBridge bridge, IBridgeLogger logger)
    {
        _ = Task.Run(() =>
        {
            try
            {
                bridge.Dispose();
            }
            catch (Exception ex)
            {
                logger.Warn($"[AUProxy] Background bridge dispose failed: {ex.Message}");
            }
        });
    }

    public static BridgeStats? GetActiveStats()
    {
        var bridge = _activeBridge;
        return bridge?.GetStats();
    }

    public static string GetStatusPlainText()
    {
        var stats = GetActiveStats();
        if (stats == null)
            return "未连接 (待命)";

        return stats.Value.State switch
        {
            BridgeState.Connected => "已连接 (WSS中转)",
            BridgeState.Connecting => "连接中...",
            BridgeState.Reconnecting => "无感重连中...",
            BridgeState.Failed => "连接失败",
            _ => "未连接 (待命)",
        };
    }

    public static string GetStatusTag()
    {
        var bridge = _activeBridge;
        if (bridge == null)
            return string.Empty;

        return bridge.State switch
        {
            BridgeState.Connected => "<color=#4FC3F7>[WSS中转]</color>",
            BridgeState.Connecting => "<color=#81D4FA>[WSS连接中]</color>",
            BridgeState.Reconnecting => "<color=#FFB74D>[WSS重连中...]</color>",
            BridgeState.Failed => "<color=#E57373>[WSS连接失败]</color>",
            _ => string.Empty,
        };
    }
}
