using HarmonyLib;

namespace AUProxy.Plugin.Patches;

/// <summary>
/// Shows a compact status badge on PingTracker when a proxy session is active.
/// Caches the combined string to avoid per-frame allocations when text/status are unchanged.
/// </summary>
[HarmonyPatch(typeof(PingTracker), nameof(PingTracker.Update))]
internal static class PingTrackerPatch
{
    private static string? _lastBaseText;
    private static string? _lastTag;
    private static string? _lastCombined;

    public static void Postfix(PingTracker __instance)
    {
        if (__instance == null || __instance.text == null)
            return;

        var tag = ProxySessionManager.GetStatusTag();
        if (string.IsNullOrEmpty(tag))
            return;

        var current = __instance.text.text;
        if (current == null || string.Equals(current, _lastCombined, StringComparison.Ordinal))
            return;

        if (string.Equals(current, _lastBaseText, StringComparison.Ordinal) &&
            string.Equals(tag, _lastTag, StringComparison.Ordinal) &&
            _lastCombined != null)
        {
            __instance.text.text = _lastCombined;
            return;
        }

        if (current.Contains("[WSS", StringComparison.Ordinal))
            return;

        _lastBaseText = current;
        _lastTag = tag;
        _lastCombined = $"{current}\n{tag}";
        __instance.text.text = _lastCombined;
    }
}
