using System.Net;
using System.Net.Sockets;

namespace AUProxy.Core.Config;

/// <summary>
/// Redacts server IPs, private domains, non-default ports, credentials, and query strings
/// before displaying endpoints in the in-game overlay UI (safe for streaming/screenshots).
/// </summary>
public static class EndpointMasker
{
    public const string UnconfiguredWssText = "(未配置)";
    public const string UnconfiguredTargetsText = "(未配置 - 所有服务器直连)";

    public static string MaskWssUrl(string? rawUrl)
    {
        if (string.IsNullOrWhiteSpace(rawUrl))
            return UnconfiguredWssText;

        var trimmed = rawUrl.Trim();
        if (Uri.TryCreate(trimmed, UriKind.Absolute, out var uri) && !string.IsNullOrEmpty(uri.Host))
        {
            var isLoopback = ProxyConfigModel.IsLoopbackHost(uri.Host);
            var maskedHost = MaskHost(uri.Host);
            if (maskedHost.Contains(':') && !maskedHost.StartsWith("[", StringComparison.Ordinal))
                maskedHost = $"[{maskedHost}]";

            var portPart = string.Empty;
            if (!uri.IsDefaultPort && uri.Port > 0)
                portPart = isLoopback ? $":{uri.Port}" : ":****";

            var pathPart = MaskPath(uri.AbsolutePath);
            return $"{uri.Scheme.ToLowerInvariant()}://{maskedHost}{portPart}{pathPart}";
        }

        return MaskHostSpec(trimmed);
    }

    public static string MaskTargetsDisplay(string? targetServersRaw, string? serverRoutesRaw)
    {
        var parts = new List<string>();

        var maskedTargets = MaskTargetServers(targetServersRaw);
        if (!string.IsNullOrEmpty(maskedTargets))
            parts.Add(maskedTargets);

        var maskedRoutes = MaskServerRoutes(serverRoutesRaw);
        if (!string.IsNullOrEmpty(maskedRoutes))
            parts.Add(maskedRoutes);

        return parts.Count == 0 ? UnconfiguredTargetsText : string.Join(", ", parts);
    }

    public static string MaskTargetServers(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
            return string.Empty;

        var masked = new List<string>();
        foreach (var entry in raw.Split(new[] { ',', ';', '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries))
        {
            var item = MaskHostSpec(entry);
            if (!string.IsNullOrEmpty(item))
                masked.Add(item);
        }
        return string.Join(", ", masked);
    }

    public static string MaskServerRoutes(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
            return string.Empty;

        var masked = new List<string>();
        foreach (var entry in raw.Split(new[] { ',', ';', '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries))
        {
            var trimmed = entry.Trim();
            if (string.IsNullOrEmpty(trimmed))
                continue;

            var arrowIdx = trimmed.IndexOf("=>", StringComparison.Ordinal);
            if (arrowIdx <= 0)
            {
                masked.Add(MaskHostSpec(trimmed));
                continue;
            }

            var matchPart = trimmed[..arrowIdx].Trim();
            var destPart = trimmed[(arrowIdx + 2)..].Trim();
            var maskedMatch = MaskHostSpec(matchPart);

            var pipeIdx = destPart.IndexOf('|');
            if (pipeIdx >= 0)
            {
                var node = destPart[..pipeIdx].Trim();
                var wssOverride = destPart[(pipeIdx + 1)..].Trim();
                var maskedOverride = string.IsNullOrEmpty(wssOverride) ? string.Empty : $"|{MaskWssUrl(wssOverride)}";
                masked.Add($"{maskedMatch}=>{node}{maskedOverride}");
            }
            else
            {
                masked.Add($"{maskedMatch}=>{destPart}");
            }
        }
        return string.Join(", ", masked);
    }

    public static string MaskHostSpec(string? rawSpec)
    {
        if (string.IsNullOrWhiteSpace(rawSpec))
            return string.Empty;

        var s = rawSpec.Trim();

        // Absolute URL (e.g. http(s)://host:port/path or ws(s)://...)
        if (Uri.TryCreate(s, UriKind.Absolute, out var uri) &&
            !string.IsNullOrEmpty(uri.Host) &&
            s.Contains("://", StringComparison.Ordinal))
        {
            var isLoopback = ProxyConfigModel.IsLoopbackHost(uri.Host);
            var maskedHost = MaskHost(uri.Host);
            if (maskedHost.Contains(':') && !maskedHost.StartsWith("[", StringComparison.Ordinal))
                maskedHost = $"[{maskedHost}]";
            var portPart = !uri.IsDefaultPort && uri.Port > 0
                ? (isLoopback ? $":{uri.Port}" : ":****")
                : string.Empty;
            return $"{uri.Scheme.ToLowerInvariant()}://{maskedHost}{portPart}";
        }

        // Bracketed IPv6: [2001:db8::1] or [2001:db8::1]:22023
        if (s.StartsWith("[", StringComparison.Ordinal))
        {
            var closeIdx = s.IndexOf(']');
            if (closeIdx > 1)
            {
                var ipv6 = s[1..closeIdx];
                var isLoopback = ProxyConfigModel.IsLoopbackHost(ipv6);
                var maskedV6 = MaskHost(ipv6);
                if (closeIdx + 1 < s.Length && s[closeIdx + 1] == ':')
                {
                    var portStr = s[(closeIdx + 2)..];
                    var portPart = isLoopback && ushort.TryParse(portStr, out var lp) ? $":{lp}" : ":****";
                    return $"[{maskedV6}]{portPart}";
                }
                return $"[{maskedV6}]";
            }
        }

        // Strip trailing path/query/fragment before masking host[:port]
        var cutIdx = s.IndexOfAny(new[] { '/', '?', '#' });
        if (cutIdx >= 0)
            s = s[..cutIdx];

        // Single colon => host:port (multiple colons => bare IPv6 without port)
        var firstColon = s.IndexOf(':');
        if (firstColon > 0 && s.LastIndexOf(':') == firstColon)
        {
            var hostPart = s[..firstColon];
            var portPartRaw = s[(firstColon + 1)..];
            var isLoopback = ProxyConfigModel.IsLoopbackHost(hostPart);
            var maskedHost = MaskHost(hostPart);
            var maskedPort = isLoopback && ushort.TryParse(portPartRaw, out var lp) ? $":{lp}" : ":****";
            return $"{maskedHost}{maskedPort}";
        }

        return MaskHost(s);
    }

    public static string MaskHost(string? rawHost)
    {
        if (string.IsNullOrWhiteSpace(rawHost))
            return string.Empty;

        var host = rawHost.Trim();
        if (host.StartsWith("[", StringComparison.Ordinal) && host.EndsWith("]", StringComparison.Ordinal) && host.Length > 2)
            host = host[1..^1];

        if (ProxyConfigModel.IsLoopbackHost(host))
            return host.ToLowerInvariant();

        if (IPAddress.TryParse(host, out var ip))
        {
            if (ip.IsIPv4MappedToIPv6)
                ip = ip.MapToIPv4();

            if (ip.AddressFamily == AddressFamily.InterNetwork)
            {
                var bytes = ip.GetAddressBytes();
                return $"{bytes[0]}.***.***.{bytes[3]}";
            }

            if (ip.AddressFamily == AddressFamily.InterNetworkV6)
            {
                var canonical = ip.ToString();
                var segments = canonical.Split(':', StringSplitOptions.RemoveEmptyEntries);
                if (segments.Length >= 2)
                    return $"{segments[0]}:***:{segments[^1]}";
                return "***";
            }
        }

        var normalized = host.TrimEnd('.').ToLowerInvariant();
        if (string.IsNullOrEmpty(normalized))
            return "***";

        var labels = normalized.Split('.', StringSplitOptions.RemoveEmptyEntries);
        if (labels.Length == 1)
            return MaskLabel(labels[0]);

        for (var i = 0; i < labels.Length - 1; i++)
            labels[i] = MaskLabel(labels[i]);

        return string.Join(".", labels);
    }

    private static string MaskLabel(string label)
    {
        if (label.Length <= 1)
            return "*";
        if (label.Length == 2)
            return $"{label[0]}*";
        return $"{label[0]}***";
    }

    private static string MaskPath(string absolutePath)
    {
        if (string.IsNullOrEmpty(absolutePath) || absolutePath == "/")
            return string.Empty;

        var segments = absolutePath.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (segments.Length == 0)
            return string.Empty;
        if (segments.Length == 1)
            return $"/{segments[0]}";
        return $"/{segments[0]}/***";
    }
}
