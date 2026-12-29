using AUProxy.Core.Config;
using AUProxy.Core.Transport;
using Il2CppInterop.Runtime.InteropTypes.Arrays;
using UnityEngine;
using Object = UnityEngine.Object;

namespace AUProxy.Plugin.UI;

/// <summary>
/// Independent floating IMGUI overlay toggled by a configurable F1-F12 hotkey.
/// Avoids patching or overlapping any vanilla OptionsMenuBehaviour UI elements.
/// </summary>
internal sealed class AUProxyOverlayBehaviour : MonoBehaviour
{
    private const float WindowWidth = 420f;
    private const float WindowHeight = 380f;
    private const float HeaderHeight = 36f;

    private bool _isOpen;
    private bool _initializedPosition;
    private bool _dragging;
    private Vector2 _dragOffset;
    private Rect _windowRect = new(40f, 40f, WindowWidth, WindowHeight);

    private bool _stylesReady;
    private string? _lastGuiError;
    private string? _cachedRawWssUrl;
    private string _cachedMaskedWssLabel = "中转地址：未配置";
    private string? _cachedRawTargets;
    private string? _cachedRawRoutes;
    private string _cachedMaskedTargetsLabel = "目标私服：未配置";
    private Font? _uiFont;
    private Texture2D? _panelBgTex;
    private Texture2D? _headerBgTex;
    private Texture2D? _borderTex;
    private Texture2D? _cardBgTex;
    private Texture2D? _btnOnTex;
    private Texture2D? _btnOnHoverTex;
    private Texture2D? _btnOffTex;
    private Texture2D? _btnOffHoverTex;
    private Texture2D? _btnSubtleTex;
    private Texture2D? _btnSubtleHoverTex;

    private GUIStyle? _panelBoxStyle;
    private GUIStyle? _headerBoxStyle;
    private GUIStyle? _borderBoxStyle;
    private GUIStyle? _cardBoxStyle;
    private GUIStyle? _titleStyle;
    private GUIStyle? _primaryOnStyle;
    private GUIStyle? _primaryOffStyle;
    private GUIStyle? _subtleBtnStyle;
    private GUIStyle? _closeBtnStyle;
    private GUIStyle? _labelStyle;
    private GUIStyle? _labelBoldStyle;
    private GUIStyle? _hotkeyValueStyle;
    private GUIStyle? _hintStyle;
    private GUIStyle? _optionBtnStyle;

    public AUProxyOverlayBehaviour(IntPtr ptr) : base(ptr) { }

    private void Update()
    {
        if (Input.GetKeyDown(AUProxyPlugin.CurrentToggleHotkey))
        {
            _isOpen = !_isOpen;
            if (_isOpen)
                EnsureInitialPosition();
        }
        else if (_isOpen && Input.GetKeyDown(KeyCode.Escape))
        {
            _isOpen = false;
            _dragging = false;
        }
    }

    private void OnGUI()
    {
        if (!_isOpen)
            return;

        try
        {
            DrawOverlay();
        }
        catch (Exception ex)
        {
            var err = ex.ToString();
            if (_lastGuiError != err)
            {
                _lastGuiError = err;
                AUProxyPlugin.LogSource.LogError($"[AUProxy] Overlay OnGUI error: {err}");
            }
        }
    }

    private void DrawOverlay()
    {
        EnsureInitialPosition();
        EnsureStyles();
        ClampWindow();

        var ev = Event.current;
        var closeBtnRect = new Rect(_windowRect.xMax - 36f, _windowRect.y + 4f, 30f, HeaderHeight - 8f);
        var headerDragRect = new Rect(_windowRect.x, _windowRect.y, _windowRect.width - 40f, HeaderHeight);

        if (ev != null)
        {
            if (ev.type == EventType.MouseDown && ev.button == 0 && headerDragRect.Contains(ev.mousePosition))
            {
                _dragging = true;
                _dragOffset = ev.mousePosition - new Vector2(_windowRect.x, _windowRect.y);
                ev.Use();
            }
            else if (ev.type == EventType.MouseDrag && _dragging)
            {
                _windowRect.position = ev.mousePosition - _dragOffset;
                ClampWindow();
                ev.Use();
            }
            else if (ev.type == EventType.MouseUp && _dragging)
            {
                _dragging = false;
                ev.Use();
            }
        }

        // Outer border & panel background (GUI.Box is unstripped in IL2CPP; GUI.DrawTexture is stripped).
        DrawSolidRect(new Rect(_windowRect.x - 1f, _windowRect.y - 1f, _windowRect.width + 2f, _windowRect.height + 2f), _borderBoxStyle);
        DrawSolidRect(_windowRect, _panelBoxStyle);
        DrawSolidRect(new Rect(_windowRect.x, _windowRect.y, _windowRect.width, HeaderHeight), _headerBoxStyle);

        // Header bar.
        var hotkeyName = AUProxyPlugin.CurrentToggleHotkeyName;
        GUI.Label(
            new Rect(_windowRect.x + 14f, _windowRect.y, _windowRect.width - 56f, HeaderHeight),
            $"AUProxy 中转代理  [{hotkeyName}]",
            _titleStyle!);

        if (GUI.Button(closeBtnRect, "×", _closeBtnStyle!))
        {
            _isOpen = false;
            _dragging = false;
            return;
        }

        var x = _windowRect.x + 16f;
        var w = _windowRect.width - 32f;
        var y = _windowRect.y + HeaderHeight + 14f;

        // Primary proxy toggle button.
        var enabled = AUProxyPlugin.ProxyEnabled.Value;
        var primaryLabel = enabled ? "TCP/WSS 稳定中转模式：已开启" : "TCP/WSS 稳定中转模式：已关闭";
        if (GUI.Button(new Rect(x, y, w, 46f), primaryLabel, enabled ? _primaryOnStyle! : _primaryOffStyle!))
        {
            var next = !enabled;
            AUProxyPlugin.ProxyEnabled.Value = next;
            AUProxyPlugin.SaveConfig();
            if (!next)
                ProxySessionManager.StopActive("toggled off in overlay");
            AUProxyPlugin.LogSource.LogInfo($"[AUProxy] Proxy toggled {(next ? "ON" : "OFF")} via {hotkeyName} overlay.");
        }
        y += 58f;

        // Live status card.
        var cardRect = new Rect(x, y, w, 122f);
        DrawSolidRect(new Rect(cardRect.x - 1f, cardRect.y - 1f, cardRect.width + 2f, cardRect.height + 2f), _borderBoxStyle);
        DrawSolidRect(cardRect, _cardBoxStyle);

        var stats = ProxySessionManager.GetActiveStats();
        var statusText = ProxySessionManager.GetStatusPlainText();
        var statusColor = stats?.State switch
        {
            BridgeState.Connected => "#4ADE80",
            BridgeState.Connecting => "#38BDF8",
            BridgeState.Reconnecting => "#FBBF24",
            BridgeState.Failed => "#F87171",
            _ => "#CBD5E1",
        };

        var cy = cardRect.y + 10f;
        GUI.Label(new Rect(cardRect.x + 12f, cy, cardRect.width - 24f, 22f), $"当前状态：<color={statusColor}>{statusText}</color>", _labelBoldStyle!);
        cy += 24f;

        if (stats.HasValue && stats.Value.LocalPort > 0)
        {
            var s = stats.Value;
            GUI.Label(
                new Rect(cardRect.x + 12f, cy, cardRect.width - 24f, 22f),
                $"本地桥接：127.0.0.1:{s.LocalPort}  |  重连 {s.ReconnectCount}  |  丢弃旧包 {s.DroppedUnreliable}",
                _labelStyle!);
        }
        else
        {
            GUI.Label(new Rect(cardRect.x + 12f, cy, cardRect.width - 24f, 22f), "本地桥接：未启动（进入私服房间时自动建立）", _labelStyle!);
        }
        cy += 22f;

        var rawWss = AUProxyPlugin.WssUrl.Value ?? string.Empty;
        if (!string.Equals(_cachedRawWssUrl, rawWss, StringComparison.Ordinal))
        {
            _cachedRawWssUrl = rawWss;
            _cachedMaskedWssLabel = $"中转地址：{TrimMiddle(EndpointMasker.MaskWssUrl(rawWss), 42)}";
        }
        GUI.Label(new Rect(cardRect.x + 12f, cy, cardRect.width - 24f, 24f), _cachedMaskedWssLabel, _labelStyle!);
        cy += 22f;

        var rawTargets = AUProxyPlugin.TargetServers.Value ?? string.Empty;
        var rawRoutes = AUProxyPlugin.ServerRoutes.Value ?? string.Empty;
        if (!string.Equals(_cachedRawTargets, rawTargets, StringComparison.Ordinal) ||
            !string.Equals(_cachedRawRoutes, rawRoutes, StringComparison.Ordinal))
        {
            _cachedRawTargets = rawTargets;
            _cachedRawRoutes = rawRoutes;
            var targets = EndpointMasker.MaskTargetsDisplay(rawTargets, rawRoutes);
            _cachedMaskedTargetsLabel = $"目标私服：{TrimMiddle(targets, 42)}";
        }
        GUI.Label(new Rect(cardRect.x + 12f, cy, cardRect.width - 24f, 24f), _cachedMaskedTargetsLabel, _labelStyle!);

        y += 134f;

        // Quick option toggles.
        var dtlsOff = AUProxyPlugin.DisableDtlsWhenProxied.Value;
        if (GUI.Button(
                new Rect(x, y, w, 32f),
                $"  中转时关闭内层 DTLS：{(dtlsOff ? "<color=#4ADE80>开</color>" : "<color=#CBD5E1>关</color>")}",
                _optionBtnStyle!))
        {
            AUProxyPlugin.DisableDtlsWhenProxied.Value = !dtlsOff;
            AUProxyPlugin.SaveConfig();
        }
        y += 38f;

        var promptTimeout = AUProxyPlugin.PromptOnUdpTimeout.Value;
        if (GUI.Button(
                new Rect(x, y, w, 32f),
                $"  UDP 超时断线弹窗提示：{(promptTimeout ? "<color=#4ADE80>开</color>" : "<color=#CBD5E1>关</color>")}",
                _optionBtnStyle!))
        {
            AUProxyPlugin.PromptOnUdpTimeout.Value = !promptTimeout;
            AUProxyPlugin.SaveConfig();
        }
        y += 42f;

        // Hotkey selector row (F1-F12).
        GUI.Label(new Rect(x, y, 130f, 30f), "呼出快捷键 (F1~F12)：", _labelStyle!);
        if (GUI.Button(new Rect(x + w - 148f, y, 36f, 30f), "<", _subtleBtnStyle!))
        {
            AUProxyPlugin.ToggleHotkey.Value = HotkeyConfig.StepHotkey(hotkeyName, -1);
            AUProxyPlugin.SaveConfig();
        }
        GUI.Label(new Rect(x + w - 108f, y, 68f, 30f), hotkeyName, _hotkeyValueStyle!);
        if (GUI.Button(new Rect(x + w - 36f, y, 36f, 30f), ">", _subtleBtnStyle!))
        {
            AUProxyPlugin.ToggleHotkey.Value = HotkeyConfig.StepHotkey(hotkeyName, 1);
            AUProxyPlugin.SaveConfig();
        }
        y += 38f;

        // Footer hint.
        GUI.Label(
            new Rect(x, y, w, 24f),
            $"开关变更在下次加入/创建房间生效 · 按 {hotkeyName} 或 ESC 关闭",
            _hintStyle!);
    }

    private void OnDestroy()
    {
        DestroyIfAlive(_uiFont);
        DestroyIfAlive(_panelBgTex);
        DestroyIfAlive(_headerBgTex);
        DestroyIfAlive(_borderTex);
        DestroyIfAlive(_cardBgTex);
        DestroyIfAlive(_btnOnTex);
        DestroyIfAlive(_btnOnHoverTex);
        DestroyIfAlive(_btnOffTex);
        DestroyIfAlive(_btnOffHoverTex);
        DestroyIfAlive(_btnSubtleTex);
        DestroyIfAlive(_btnSubtleHoverTex);
    }

    private void EnsureInitialPosition()
    {
        if (_initializedPosition)
            return;
        _initializedPosition = true;
        _windowRect = new Rect(
            Mathf.Max(10f, (Screen.width - WindowWidth) * 0.5f),
            Mathf.Max(10f, (Screen.height - WindowHeight) * 0.5f),
            WindowWidth,
            WindowHeight);
    }

    private void ClampWindow()
    {
        var maxX = Mathf.Max(0f, Screen.width - _windowRect.width);
        var maxY = Mathf.Max(0f, Screen.height - _windowRect.height);
        _windowRect.x = Mathf.Clamp(_windowRect.x, 0f, maxX);
        _windowRect.y = Mathf.Clamp(_windowRect.y, 0f, maxY);
    }

    private void EnsureStyles()
    {
        if (_stylesReady && _panelBgTex != null && _titleStyle != null)
            return;

        _panelBgTex = MakeSolidTexture(new Color(0.08f, 0.10f, 0.14f, 0.96f));
        _headerBgTex = MakeSolidTexture(new Color(0.12f, 0.16f, 0.22f, 0.98f));
        _borderTex = MakeSolidTexture(new Color(0.28f, 0.35f, 0.45f, 1f));
        _cardBgTex = MakeSolidTexture(new Color(0.11f, 0.14f, 0.19f, 0.98f));
        _btnOnTex = MakeSolidTexture(new Color(0.11f, 0.52f, 0.29f, 1f));
        _btnOnHoverTex = MakeSolidTexture(new Color(0.14f, 0.62f, 0.35f, 1f));
        _btnOffTex = MakeSolidTexture(new Color(0.22f, 0.27f, 0.35f, 1f));
        _btnOffHoverTex = MakeSolidTexture(new Color(0.29f, 0.35f, 0.45f, 1f));
        _btnSubtleTex = MakeSolidTexture(new Color(0.16f, 0.20f, 0.27f, 1f));
        _btnSubtleHoverTex = MakeSolidTexture(new Color(0.24f, 0.30f, 0.40f, 1f));

        try
        {
            var fontNames = new Il2CppStringArray(new[] { "Microsoft YaHei", "Microsoft YaHei UI", "SimHei", "Segoe UI" });
            _uiFont = Font.CreateDynamicFontFromOSFont(fontNames, 14);
            if (_uiFont != null)
                _uiFont.hideFlags = HideFlags.HideAndDontSave;
        }
        catch (Exception ex)
        {
            AUProxyPlugin.LogSource.LogWarning($"[AUProxy] Failed to create OS font for overlay: {ex.Message}");
        }

        _panelBoxStyle = MakeBoxStyle(_panelBgTex);
        _headerBoxStyle = MakeBoxStyle(_headerBgTex);
        _borderBoxStyle = MakeBoxStyle(_borderTex);
        _cardBoxStyle = MakeBoxStyle(_cardBgTex);

        _titleStyle = new GUIStyle
        {
            font = _uiFont,
            fontSize = 15,
            fontStyle = FontStyle.Bold,
            alignment = TextAnchor.MiddleLeft,
        };
        _titleStyle.normal.textColor = new Color(0.95f, 0.97f, 1f, 1f);

        _primaryOnStyle = MakeButtonStyle(_btnOnTex, _btnOnHoverTex, 15, FontStyle.Bold, TextAnchor.MiddleCenter);
        _primaryOffStyle = MakeButtonStyle(_btnOffTex, _btnOffHoverTex, 15, FontStyle.Bold, TextAnchor.MiddleCenter);
        _subtleBtnStyle = MakeButtonStyle(_btnSubtleTex, _btnSubtleHoverTex, 13, FontStyle.Bold, TextAnchor.MiddleCenter);
        _optionBtnStyle = MakeButtonStyle(_btnSubtleTex, _btnSubtleHoverTex, 13, FontStyle.Normal, TextAnchor.MiddleLeft);
        _optionBtnStyle.richText = true;

        _closeBtnStyle = MakeButtonStyle(_headerBgTex, _btnOffHoverTex, 16, FontStyle.Bold, TextAnchor.MiddleCenter);
        _closeBtnStyle.normal.textColor = new Color(0.85f, 0.90f, 0.96f, 1f);

        _labelStyle = new GUIStyle
        {
            font = _uiFont,
            fontSize = 13,
            alignment = TextAnchor.MiddleLeft,
            wordWrap = false,
            richText = true,
        };
        _labelStyle.normal.textColor = new Color(0.82f, 0.87f, 0.93f, 1f);

        _labelBoldStyle = new GUIStyle(_labelStyle)
        {
            fontStyle = FontStyle.Bold,
            alignment = TextAnchor.MiddleLeft,
            richText = true,
        };
        _labelBoldStyle.normal.textColor = Color.white;

        _hotkeyValueStyle = new GUIStyle(_labelBoldStyle)
        {
            alignment = TextAnchor.MiddleCenter,
        };

        _hintStyle = new GUIStyle
        {
            font = _uiFont,
            fontSize = 12,
            alignment = TextAnchor.MiddleCenter,
        };
        _hintStyle.normal.textColor = new Color(0.60f, 0.67f, 0.76f, 1f);

        _stylesReady = true;
    }

    private GUIStyle MakeButtonStyle(
        Texture2D normalTex,
        Texture2D hoverTex,
        int fontSize,
        FontStyle fontStyle,
        TextAnchor alignment)
    {
        var style = new GUIStyle
        {
            font = _uiFont,
            fontSize = fontSize,
            fontStyle = fontStyle,
            alignment = alignment,
            richText = true,
        };
        style.normal.background = normalTex;
        style.normal.textColor = Color.white;
        style.hover.background = hoverTex;
        style.hover.textColor = Color.white;
        style.active.background = hoverTex;
        style.active.textColor = Color.white;
        return style;
    }

    private static GUIStyle MakeBoxStyle(Texture2D bgTex)
    {
        var style = new GUIStyle();
        style.normal.background = bgTex;
        return style;
    }

    private static Texture2D MakeSolidTexture(Color color)
    {
        var tex = new Texture2D(1, 1);
        tex.SetPixel(0, 0, color);
        tex.Apply();
        tex.hideFlags = HideFlags.HideAndDontSave;
        return tex;
    }

    private static void DrawSolidRect(Rect rect, GUIStyle? style)
    {
        if (style != null)
            GUI.Box(rect, string.Empty, style);
    }

    private static void DestroyIfAlive(Object? obj)
    {
        if (obj != null)
            Object.Destroy(obj);
    }

    private static string TrimMiddle(string value, int maxLen)
    {
        if (value.Length <= maxLen || maxLen < 10)
            return value;
        var head = (maxLen - 3) / 2;
        var tail = maxLen - 3 - head;
        return $"{value[..head]}...{value[^tail..]}";
    }
}
