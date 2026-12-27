namespace AUProxy.Core.Config;

/// <summary>
/// Validates and cycles F1-F12 overlay toggle hotkeys.
/// </summary>
public static class HotkeyConfig
{
    public const string DefaultHotkey = "F9";

    public static readonly string[] SupportedHotkeys =
    {
        "F1", "F2", "F3", "F4", "F5", "F6",
        "F7", "F8", "F9", "F10", "F11", "F12",
    };

    public static bool TryNormalizeFunctionKey(string? raw, out string normalized, out int functionKeyNumber)
    {
        normalized = DefaultHotkey;
        functionKeyNumber = 9;

        if (string.IsNullOrWhiteSpace(raw))
            return false;

        var trimmed = raw.Trim().ToUpperInvariant();
        if (trimmed.Length < 2 || trimmed.Length > 3 || trimmed[0] != 'F')
            return false;

        if (!int.TryParse(trimmed.AsSpan(1), out var num) || num < 1 || num > 12)
            return false;

        normalized = $"F{num}";
        functionKeyNumber = num;
        return true;
    }

    public static string NormalizeOrDefault(string? raw)
        => TryNormalizeFunctionKey(raw, out var normalized, out _) ? normalized : DefaultHotkey;

    public static string StepHotkey(string? current, int delta)
    {
        TryNormalizeFunctionKey(current, out _, out var num);
        var zeroBased = num - 1;
        var next = ((zeroBased + delta) % SupportedHotkeys.Length + SupportedHotkeys.Length) % SupportedHotkeys.Length;
        return SupportedHotkeys[next];
    }
}
