using BepInEx;
using BepInEx.Configuration;
using BepInEx.Logging;
using BepInEx.Unity.IL2CPP;
using HarmonyLib;

namespace AUProxy.Plugin;

[BepInPlugin(PluginGuid, PluginName, PluginVersion)]
[BepInProcess("Among Us.exe")]
public sealed class AUProxyPlugin : BasePlugin
{
    public const string PluginGuid = "com.auproxy.plugin";
    public const string PluginName = "AUProxy";
    public const string PluginVersion = "1.0.0";

    private static AUProxyPlugin? _instance;
    private Harmony? _harmony;

    internal static ManualLogSource LogSource { get; private set; } = null!;

    // [General]
    internal static ConfigEntry<bool> ProxyEnabled { get; private set; } = null!;
    internal static ConfigEntry<bool> PromptOnUdpTimeout { get; private set; } = null!;
    internal static ConfigEntry<bool> DisableDtlsWhenProxied { get; private set; } = null!;
    internal static ConfigEntry<bool> DropUnreliableOnCongestion { get; private set; } = null!;
    internal static ConfigEntry<int> ResumeTimeoutSeconds { get; private set; } = null!;

    // [Relay]
    internal static ConfigEntry<string> WssUrl { get; private set; } = null!;
    internal static ConfigEntry<string> RelayToken { get; private set; } = null!;
    internal static ConfigEntry<string> DefaultNode { get; private set; } = null!;
    internal static ConfigEntry<string> ServerRoutes { get; private set; } = null!;
    internal static ConfigEntry<string> TargetServers { get; private set; } = null!;

    public override void Load()
    {
        _instance = this;
        LogSource = Log;

        ProxyEnabled = Config.Bind(
            "General",
            "Enabled",
            false,
            "是否启用 TCP/WSS 稳定中转模式（默认关闭，也可在游戏内设置菜单一键切换）。");

        PromptOnUdpTimeout = Config.Bind(
            "General",
            "PromptOnUdpTimeout",
            true,
            "连接私服出现 UDP 超时断线（如 Sent 6 pings）时，在弹窗上提示并允许一键开启中转。");

        DisableDtlsWhenProxied = Config.Bind(
            "General",
            "DisableDtlsWhenProxied",
            true,
            "走 WSS 中转时关闭内层 DTLS（WSS 本身已是 TLS 加密，且可让服务端丢弃拥塞的 0x00 位置包）。若私服强制要求 DTLS，请设为 false。");

        DropUnreliableOnCongestion = Config.Bind(
            "General",
            "DropUnreliableOnCongestion",
            true,
            "拥塞或短时断连时丢弃过时的不可靠位置包（Hazel 0x00），防止恢复后瞬移回放。");

        ResumeTimeoutSeconds = Config.Bind(
            "General",
            "ResumeTimeoutSeconds",
            30,
            "WebSocket 意外断开后尝试无感重连并保留会话的最长秒数（5~120）。");

        WssUrl = Config.Bind(
            "Relay",
            "WssUrl",
            "wss://au.example.com/ws-tunnel",
            "默认 AUProxy 中转 WebSocket 地址（推荐走 443 端口 wss://）。");

        RelayToken = Config.Bind(
            "Relay",
            "RelayToken",
            "",
            "可选鉴权令牌（需与服务端 relay_token / AUPROXY_TOKEN 一致）。");

        DefaultNode = Config.Bind(
            "Relay",
            "DefaultNode",
            "default",
            "TargetServers 命中的默认服务端节点别名。");

        ServerRoutes = Config.Bind(
            "Relay",
            "ServerRoutes",
            "",
            "高级多节点路由规则，逗号分隔：host[:port]=>node[|wssUrl]。示例：hk.example.com=>hk,us.example.com:22023=>us|wss://us.example.com/ws-tunnel");

        TargetServers = Config.Bind(
            "Relay",
            "TargetServers",
            "",
            "需要走中转的自建 Impostor 私服域名或 IP（逗号分隔，可带端口）。未列出的官方服始终直连不经过代理。");

        ProxySessionManager.Initialize(new BepInExBridgeLogger(Log));

        void OnConfigChanged(object? sender, EventArgs e) => ProxySessionManager.RebuildConfig();
        DisableDtlsWhenProxied.SettingChanged += OnConfigChanged;
        DropUnreliableOnCongestion.SettingChanged += OnConfigChanged;
        ResumeTimeoutSeconds.SettingChanged += OnConfigChanged;
        WssUrl.SettingChanged += OnConfigChanged;
        RelayToken.SettingChanged += OnConfigChanged;
        DefaultNode.SettingChanged += OnConfigChanged;
        ServerRoutes.SettingChanged += OnConfigChanged;
        TargetServers.SettingChanged += OnConfigChanged;

        AppDomain.CurrentDomain.ProcessExit += OnProcessExit;

        _harmony = new Harmony(PluginGuid);
        _harmony.PatchAll();

        Log.LogInfo($"AUProxy {PluginVersion} loaded (Enabled={ProxyEnabled.Value}, WssUrl={WssUrl.Value}).");
    }

    public override bool Unload()
    {
        AppDomain.CurrentDomain.ProcessExit -= OnProcessExit;
        ProxySessionManager.StopActive("plugin unload");
        _harmony?.UnpatchSelf();
        _harmony = null;
        return base.Unload();
    }

    internal static void SaveConfig()
    {
        try
        {
            _instance?.Config.Save();
        }
        catch (Exception ex)
        {
            LogSource.LogWarning($"[AUProxy] Failed to save config: {ex.Message}");
        }
    }

    private static void OnProcessExit(object? sender, EventArgs e)
    {
        ProxySessionManager.StopActive("process exit");
    }
}
