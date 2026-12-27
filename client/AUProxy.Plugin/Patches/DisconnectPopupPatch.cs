using AUProxy.Core.Diagnostics;
using HarmonyLib;
using TMPro;
using UnityEngine;
using UnityEngine.UI;
using Object = UnityEngine.Object;

namespace AUProxy.Plugin.Patches;

/// <summary>
/// Detects UDP timeout disconnects when connecting to a configured private server
/// with AUProxy turned off, and displays a one-click button to enable WSS relay mode.
/// </summary>
[HarmonyPatch(typeof(DisconnectPopup))]
internal static class DisconnectPopupPatch
{
    private const string EnableButtonName = "AUProxyEnableRelayButton";

    private static GameObject? _enableButtonObj;
    private static bool _handling;

    [HarmonyPatch(nameof(DisconnectPopup.DoShow))]
    [HarmonyPostfix]
    public static void DoShowPostfix(DisconnectPopup __instance)
    {
        EvaluateAndAugment(__instance);
    }

    [HarmonyPatch(nameof(DisconnectPopup.ShowCustom))]
    [HarmonyPostfix]
    public static void ShowCustomPostfix(DisconnectPopup __instance)
    {
        EvaluateAndAugment(__instance);
    }

    [HarmonyPatch(nameof(DisconnectPopup.OnDisable))]
    [HarmonyPostfix]
    public static void OnDisablePostfix()
    {
        if (_enableButtonObj != null)
            _enableButtonObj.SetActive(false);
    }

    private static void EvaluateAndAugment(DisconnectPopup popup)
    {
        if (_handling || popup == null)
            return;

        _handling = true;
        try
        {
            if (_enableButtonObj != null)
                _enableButtonObj.SetActive(false);

            if (!AUProxyPlugin.PromptOnUdpTimeout.Value || AUProxyPlugin.ProxyEnabled.Value)
                return;

            if (ProxySessionManager.LastAttemptedRoute == null)
                return;

            var reasonCode = 0;
            var reasonName = string.Empty;
            var customMessage = string.Empty;

            if (AmongUsClient.Instance != null)
            {
                var r = AmongUsClient.Instance.LastDisconnectReason;
                reasonCode = (int)r;
                reasonName = r.ToString();
                customMessage = AmongUsClient.Instance.LastCustomDisconnect ?? string.Empty;
            }

            var popupText = popup._textArea != null ? popup._textArea.text ?? string.Empty : string.Empty;
            var combinedMessage = string.IsNullOrEmpty(customMessage) ? popupText : $"{customMessage}\n{popupText}";

            if (!DisconnectReasonDetector.IsUdpTimeoutDisconnect(reasonCode, reasonName, combinedMessage))
                return;

            if (popup._textArea != null && !popupText.Contains("[AUProxy]", StringComparison.Ordinal))
            {
                popup._textArea.text =
                    $"{popupText}\n\n<color=#4FC3F7>[AUProxy] 检测到 UDP 连接不稳定，是否开启 TCP/WSS 稳定中转模式？</color>";
            }

            EnsureEnableButton(popup);
            if (_enableButtonObj != null)
                _enableButtonObj.SetActive(true);
        }
        catch (Exception ex)
        {
            AUProxyPlugin.LogSource.LogWarning($"[AUProxy] DisconnectPopup augment failed: {ex.Message}");
        }
        finally
        {
            _handling = false;
        }
    }

    private static void EnsureEnableButton(DisconnectPopup popup)
    {
        if (_enableButtonObj != null)
            return;

        var backElem = popup.BackButton;
        if (backElem == null || backElem.transform.parent == null)
            return;

        var clone = Object.Instantiate(backElem.gameObject, backElem.transform.parent);
        clone.name = EnableButtonName;

        foreach (var translator in clone.GetComponentsInChildren<TextTranslatorTMP>(true))
            Object.DestroyImmediate(translator);

        // Place directly beneath the Back/Close button so we never shift vanilla layout unexpectedly.
        var backPos = backElem.transform.localPosition;
        clone.transform.localPosition = new Vector3(backPos.x, backPos.y - 0.62f, backPos.z);

        var label = clone.GetComponentInChildren<TextMeshPro>(true);
        if (label != null)
            label.text = "开启 TCP 中转";

        var sr = clone.GetComponent<SpriteRenderer>();
        if (sr != null)
            sr.color = new Color(0.18f, 0.56f, 0.36f, 1f);

        var rollover = clone.GetComponent<ButtonRolloverHandler>();
        if (rollover != null)
        {
            rollover.OutColor = new Color(0.18f, 0.56f, 0.36f, 1f);
            rollover.OverColor = new Color(0.24f, 0.68f, 0.44f, 1f);
        }

        var passiveButton = clone.GetComponent<PassiveButton>();
        if (passiveButton != null)
        {
            passiveButton.OnClick = new Button.ButtonClickedEvent();
            passiveButton.OnClick.AddListener((Action)(() => OnEnableRelayClicked(popup)));
        }

        _enableButtonObj = clone;
    }

    private static void OnEnableRelayClicked(DisconnectPopup popup)
    {
        AUProxyPlugin.ProxyEnabled.Value = true;
        AUProxyPlugin.SaveConfig();
        OptionsMenuPatch.RefreshVisual();

        if (_enableButtonObj != null)
            _enableButtonObj.SetActive(false);

        if (popup != null && popup._textArea != null)
        {
            popup._textArea.text =
                "<color=#81C784>[AUProxy] 已开启 TCP/WSS 稳定中转模式！</color>\n请关闭此窗口并重新加入或创建房间。";
        }

        AUProxyPlugin.LogSource.LogInfo("[AUProxy] User enabled TCP/WSS relay via DisconnectPopup prompt.");
    }
}
