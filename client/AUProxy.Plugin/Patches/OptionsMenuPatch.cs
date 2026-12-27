using HarmonyLib;
using TMPro;
using UnityEngine;
using UnityEngine.UI;
using Object = UnityEngine.Object;

namespace AUProxy.Plugin.Patches;

/// <summary>
/// Adds a one-click TCP/WSS relay toggle inside OptionsMenuBehaviour and shows
/// a compact status badge on PingTracker when a proxy session is active.
/// </summary>
[HarmonyPatch(typeof(OptionsMenuBehaviour), nameof(OptionsMenuBehaviour.Start))]
internal static class OptionsMenuPatch
{
    private const string ToggleObjectName = "AUProxyToggleButton";

    private static readonly Color ColorOn = new(0.18f, 0.56f, 0.36f, 1f);
    private static readonly Color ColorOnHover = new(0.24f, 0.68f, 0.44f, 1f);
    private static readonly Color ColorOff = new(0.22f, 0.25f, 0.30f, 1f);
    private static readonly Color ColorOffHover = new(0.32f, 0.36f, 0.42f, 1f);

    private static TextMeshPro? _labelText;
    private static SpriteRenderer? _background;
    private static ButtonRolloverHandler? _rollover;

    public static void Postfix(OptionsMenuBehaviour __instance)
    {
        try
        {
            if (__instance == null)
                return;

            var template = __instance.CensorChatButton
                           ?? __instance.EnableFriendInvitesButton
                           ?? __instance.ColorBlindButton
                           ?? __instance.DisableMouseMovement;
            if (template == null || template.transform.parent == null)
                return;

            var parent = template.transform.parent;
            if (parent.Find(ToggleObjectName) != null)
            {
                RefreshVisual();
                return;
            }

            var cloneObj = Object.Instantiate(template.gameObject, parent);
            cloneObj.name = ToggleObjectName;

            // Position cleanly below the lowest sibling toggle button in the same column.
            var pos = template.transform.localPosition;
            var minY = pos.y;
            var siblingToggles = parent.GetComponentsInChildren<ToggleButtonBehaviour>(true);
            foreach (var sib in siblingToggles)
            {
                if (sib == null || sib.gameObject == cloneObj)
                    continue;
                if (Mathf.Abs(sib.transform.localPosition.x - pos.x) < 0.8f &&
                    sib.transform.localPosition.y < minY)
                {
                    minY = sib.transform.localPosition.y;
                }
            }
            cloneObj.transform.localPosition = new Vector3(pos.x, minY - 0.55f, pos.z);

            // Strip localization and vanilla ToggleButtonBehaviour so our label persists.
            foreach (var translator in cloneObj.GetComponentsInChildren<TextTranslatorTMP>(true))
                Object.DestroyImmediate(translator);

            var toggleComp = cloneObj.GetComponent<ToggleButtonBehaviour>();
            if (toggleComp != null)
            {
                _labelText = toggleComp.Text;
                _background = toggleComp.Background;
                _rollover = toggleComp.Rollover;
                Object.DestroyImmediate(toggleComp);
            }
            else
            {
                _labelText = cloneObj.GetComponentInChildren<TextMeshPro>(true);
                _background = cloneObj.GetComponent<SpriteRenderer>();
                _rollover = cloneObj.GetComponent<ButtonRolloverHandler>();
            }

            var passiveButton = cloneObj.GetComponent<PassiveButton>();
            if (passiveButton != null)
            {
                passiveButton.OnClick = new Button.ButtonClickedEvent();
                passiveButton.OnClick.AddListener((Action)OnToggleClicked);
            }

            cloneObj.SetActive(true);
            RefreshVisual();
        }
        catch (Exception ex)
        {
            AUProxyPlugin.LogSource.LogWarning($"[AUProxy] Failed to inject options toggle: {ex.Message}");
        }
    }

    private static void OnToggleClicked()
    {
        var next = !AUProxyPlugin.ProxyEnabled.Value;
        AUProxyPlugin.ProxyEnabled.Value = next;
        AUProxyPlugin.SaveConfig();

        if (!next)
            ProxySessionManager.StopActive("toggled off in options");

        AUProxyPlugin.LogSource.LogInfo($"[AUProxy] Proxy toggled {(next ? "ON" : "OFF")} via OptionsMenu.");
        RefreshVisual();
    }

    internal static void RefreshVisual()
    {
        var enabled = AUProxyPlugin.ProxyEnabled.Value;

        if (_labelText != null)
            _labelText.text = enabled ? "TCP中转代理: 开" : "TCP中转代理: 关";

        if (_background != null)
            _background.color = enabled ? ColorOn : ColorOff;

        if (_rollover != null)
        {
            _rollover.OutColor = enabled ? ColorOn : ColorOff;
            _rollover.OverColor = enabled ? ColorOnHover : ColorOffHover;
        }
    }
}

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
