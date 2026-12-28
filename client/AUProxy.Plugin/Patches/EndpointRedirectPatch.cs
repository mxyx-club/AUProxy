using HarmonyLib;
using InnerNet;

namespace AUProxy.Plugin.Patches;

/// <summary>
/// Intercepts InnerNetClient.SetEndpoint to route configured private Impostor servers
/// through the local loopback UDP-over-WSS bridge while leaving official servers untouched.
/// </summary>
[HarmonyPatch(typeof(InnerNetClient), nameof(InnerNetClient.SetEndpoint))]
internal static class EndpointRedirectPatch
{
    public static void Prefix(ref string addr, ref ushort port, ref bool dtls)
    {
        try
        {
            var originalAddr = addr;
            var originalPort = port;
            var originalDtls = dtls;

            if (!AUProxyPlugin.ProxyEnabled.Value && !AUProxyPlugin.PromptOnUdpTimeout.Value)
            {
                ProxySessionManager.RecordAttempt(originalAddr, originalPort, originalDtls, null);
                ProxySessionManager.StopActive("proxy disabled");
                return;
            }

            var regionHint = GetCurrentRegionHostHint();
            var model = ProxySessionManager.ConfigModel;
            var matched = model.ResolveRoute(originalAddr, originalPort, regionHint);

            ProxySessionManager.RecordAttempt(originalAddr, originalPort, originalDtls, matched);

            if (!AUProxyPlugin.ProxyEnabled.Value)
            {
                ProxySessionManager.StopActive("proxy disabled");
                return;
            }

            if (matched == null)
            {
                ProxySessionManager.StopActive($"non-proxied endpoint {originalAddr}:{originalPort}");
                return;
            }

            var bridge = ProxySessionManager.StartForRoute(matched);
            addr = "127.0.0.1";
            port = (ushort)bridge.LocalPort;
            if (model.DisableDtlsWhenProxied)
                dtls = false;

            AUProxyPlugin.LogSource.LogInfo(
                $"[AUProxy] Redirected {originalAddr}:{originalPort} (dtls={originalDtls}) -> " +
                $"127.0.0.1:{port} (dtls={dtls}) via node={matched.Node} ({matched.WssUrl})");
        }
        catch (Exception ex)
        {
            AUProxyPlugin.LogSource.LogError($"[AUProxy] SetEndpoint redirect failed, falling back to direct UDP: {ex}");
        }
    }

    private static string? GetCurrentRegionHostHint()
    {
        try
        {
            if (!DestroyableSingleton<ServerManager>.InstanceExists)
                return null;

            var region = DestroyableSingleton<ServerManager>.Instance?.CurrentRegion;
            if (region == null)
                return null;

            if (!string.IsNullOrWhiteSpace(region.PingServer))
                return region.PingServer;

            if (!string.IsNullOrWhiteSpace(region.TargetServer))
                return region.TargetServer;

            var servers = region.Servers;
            if (servers != null && servers.Length > 0 && servers[0] != null)
                return servers[0].Ip;
        }
        catch
        {
            // Ignore region lookup issues; targetAddr matching still works.
        }

        return null;
    }
}

[HarmonyPatch(typeof(InnerNetClient), nameof(InnerNetClient.DisconnectInternal))]
internal static class DisconnectCleanupPatch
{
    public static void Postfix()
    {
        ProxySessionManager.StopActive("DisconnectInternal");
    }
}

[HarmonyPatch(typeof(InnerNetClient), nameof(InnerNetClient.OnDisconnected))]
internal static class OnDisconnectedCleanupPatch
{
    public static void Postfix()
    {
        ProxySessionManager.StopActive("OnDisconnected");
    }
}
