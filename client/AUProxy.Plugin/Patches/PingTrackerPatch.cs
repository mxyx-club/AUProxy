using HarmonyLib;

namespace AUProxy.Plugin.Patches;

/// <summary>
/// Shows a compact status badge on PingTracker when a proxy session is active.
/// </summary>
[HarmonyPatch(typeof(PingTracker), nameof(PingTracker.Update))]
internal static class PingTrackerPatch
{
    public static void Postfix(PingTracker __instance)
    {
        if (__instance == null || __instance.text == null)
            return;

        var tag = ProxySessionManager.GetStatusTag();
        if (string.IsNullOrEmpty(tag))
            return;

        var current = __instance.text.text;
        if (current != null && !current.Contains("[WSS", StringComparison.Ordinal))
            __instance.text.text = $"{current}\n{tag}";
    }
}
