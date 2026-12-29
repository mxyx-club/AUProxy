using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace AUProxy.Core.Config;

/// <summary>
/// Matches Among Us server endpoints against configured private Impostor routes
/// and constructs AUProxy WebSocket tunnel URIs. Unmatched (e.g. official) servers
/// always resolve to null so they connect directly untouched.
/// </summary>
public sealed class ProxyConfigModel
{
    private static readonly TimeSpan DnsCacheTtl = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan DnsFailureRetryTtl = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan DnsLookupTimeout = TimeSpan.FromMilliseconds(1500);

    internal Func<DateTime> UtcNowProvider { get; set; } = static () => DateTime.UtcNow;

    private readonly List<ProxyRouteRule> _rules;
    private readonly ConcurrentDictionary<string, (DateTime ExpiresUtc, IPAddress[] Addresses)> _dnsCache =
        new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, byte> _dnsInFlight =
        new(StringComparer.OrdinalIgnoreCase);

    public string WssUrl { get; }
    public string RelayToken { get; }
    public string DefaultNode { get; }
    public bool DisableDtlsWhenProxied { get; }
    public bool DropUnreliableOnCongestion { get; }
    public int ResumeTimeoutSeconds { get; }

    public IReadOnlyList<ProxyRouteRule> Rules => _rules;

    public ProxyConfigModel(
        string wssUrl,
        string relayToken = "",
        string defaultNode = "default",
        string serverRoutesRaw = "",
        string targetServersRaw = "",
        bool disableDtlsWhenProxied = true,
        bool dropUnreliableOnCongestion = true,
        int resumeTimeoutSeconds = 30)
    {
        WssUrl = (wssUrl ?? string.Empty).Trim();
        RelayToken = (relayToken ?? string.Empty).Trim();
        DefaultNode = string.IsNullOrWhiteSpace(defaultNode) ? "default" : defaultNode.Trim();
        DisableDtlsWhenProxied = disableDtlsWhenProxied;
        DropUnreliableOnCongestion = dropUnreliableOnCongestion;
        ResumeTimeoutSeconds = Math.Clamp(resumeTimeoutSeconds, 5, 120);

        _rules = new List<ProxyRouteRule>();
        ParseServerRoutes(serverRoutesRaw, _rules);
        ParseTargetServers(targetServersRaw, DefaultNode, _rules);
    }

    /// <summary>
    /// Asynchronously pre-warms DNS entries for all domain-based route rules and WSS relay hosts
    /// so main-thread ResolveRoute and initial WSS connect never stall on cold DNS lookups.
    /// </summary>
    public void PrewarmDnsCache(Func<string, IPAddress[]?>? dnsResolver = null)
    {
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        void WarmHost(string? rawHost)
        {
            var host = NormalizeHost(rawHost);
            if (string.IsNullOrEmpty(host) || IsLoopbackHost(host) || IPAddress.TryParse(host, out _) || !seen.Add(host))
                return;
            TriggerBackgroundDnsRefresh(host, dnsResolver);
        }

        void WarmWsUrlHost(string? wsUrl)
        {
            if (string.IsNullOrWhiteSpace(wsUrl))
                return;
            if (Uri.TryCreate(wsUrl.Trim(), UriKind.Absolute, out var uri))
                WarmHost(uri.Host);
        }

        WarmWsUrlHost(WssUrl);
        foreach (var rule in _rules)
        {
            WarmHost(rule.Host);
            WarmWsUrlHost(rule.WssUrlOverride);
        }
    }

    public ResolvedRoute? ResolveRoute(
        string? targetAddress,
        ushort targetPort,
        string? regionHostHint = null,
        Func<string, IPAddress[]?>? dnsResolver = null,
        bool? allowSyncDns = null)
    {
        var normalizedTarget = NormalizeHost(targetAddress);
        if (string.IsNullOrEmpty(normalizedTarget))
            return null;

        // Never proxy loopback endpoints.
        if (IsLoopbackHost(normalizedTarget))
            return null;

        if (_rules.Count == 0)
            return null;

        // 1. Direct exact host (+ optional port) match against targetAddress.
        var matched = FindMatchingRule(normalizedTarget, targetPort);

        // 2. Match against region / matchmaker host hint (useful when matchmaker returns raw IP).
        if (matched == null && !string.IsNullOrWhiteSpace(regionHostHint))
        {
            var normalizedHint = NormalizeHost(regionHostHint);
            if (!string.IsNullOrEmpty(normalizedHint) && !IsLoopbackHost(normalizedHint))
                matched = FindMatchingRule(normalizedHint, targetPort);
        }

        // 3. Cached DNS resolution for domain rules when targetAddress is an IP address.
        // In production (dnsResolver == null, allowSyncDns == null), this is strictly cache-only
        // with background single-flight refresh so Unity's main thread never stalls.
        // Prefer port-specific matches over host-only matches, consistent with FindMatchingRule.
        if (matched == null && IPAddress.TryParse(normalizedTarget, out var targetIp))
        {
            var useSyncDns = allowSyncDns ?? (dnsResolver != null);
            ProxyRouteRule? hostOnlyMatch = null;
            foreach (var rule in _rules)
            {
                if (rule.Port.HasValue && rule.Port.Value != targetPort)
                    continue;
                if (IPAddress.TryParse(rule.Host, out _))
                    continue;
                if (!rule.Port.HasValue && hostOnlyMatch != null)
                    continue;

                var resolvedIps = GetCachedAddresses(rule.Host, dnsResolver, useSyncDns);
                if (resolvedIps != null && resolvedIps.Any(ip => ip.Equals(targetIp)))
                {
                    if (rule.Port.HasValue)
                    {
                        matched = rule;
                        break;
                    }
                    hostOnlyMatch = rule;
                }
            }
            matched ??= hostOnlyMatch;
        }

        if (matched == null)
            return null;

        var finalWssUrl = string.IsNullOrWhiteSpace(matched.WssUrlOverride) ? WssUrl : matched.WssUrlOverride!;
        if (!IsValidWsUrl(finalWssUrl))
            return null;

        return new ResolvedRoute(normalizedTarget, targetPort, matched.Node, finalWssUrl);
    }

    public static Uri BuildTunnelUri(ResolvedRoute route, string sessionId, uint lastAck, bool resume = false)
    {
        var builder = new UriBuilder(route.WssUrl);
        var queryParts = new List<string>();

        var existing = builder.Query;
        if (!string.IsNullOrEmpty(existing))
        {
            var trimmed = existing.TrimStart('?');
            foreach (var part in trimmed.Split('&', StringSplitOptions.RemoveEmptyEntries))
            {
                var eq = part.IndexOf('=');
                var key = eq >= 0 ? part[..eq] : part;
                if (key.Equals("node", StringComparison.OrdinalIgnoreCase) ||
                    key.Equals("sid", StringComparison.OrdinalIgnoreCase) ||
                    key.Equals("last_ack", StringComparison.OrdinalIgnoreCase) ||
                    key.Equals("resume", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }
                queryParts.Add(part);
            }
        }

        queryParts.Add($"node={Uri.EscapeDataString(route.Node)}");
        queryParts.Add($"sid={Uri.EscapeDataString(sessionId)}");
        queryParts.Add($"last_ack={lastAck}");
        if (resume)
            queryParts.Add("resume=1");

        builder.Query = string.Join("&", queryParts);
        return builder.Uri;
    }

    public static bool IsValidWsUrl(string? url)
    {
        if (string.IsNullOrWhiteSpace(url))
            return false;
        if (!Uri.TryCreate(url, UriKind.Absolute, out var uri))
            return false;
        return uri.Scheme.Equals("wss", StringComparison.OrdinalIgnoreCase) ||
               uri.Scheme.Equals("ws", StringComparison.OrdinalIgnoreCase);
    }

    private ProxyRouteRule? FindMatchingRule(string normalizedHost, ushort? targetPort)
    {
        // Prefer port-specific matches over host-only matches.
        ProxyRouteRule? hostOnlyMatch = null;
        foreach (var rule in _rules)
        {
            if (!rule.Host.Equals(normalizedHost, StringComparison.OrdinalIgnoreCase))
                continue;

            if (rule.Port.HasValue)
            {
                if (targetPort.HasValue && rule.Port.Value == targetPort.Value)
                    return rule;
            }
            else if (hostOnlyMatch == null)
            {
                hostOnlyMatch = rule;
            }
        }
        return hostOnlyMatch;
    }

    private IPAddress[]? GetCachedAddresses(string host, Func<string, IPAddress[]?>? dnsResolver, bool useSyncDns)
    {
        var now = UtcNowProvider();
        if (_dnsCache.TryGetValue(host, out var cached))
        {
            if (cached.ExpiresUtc > now)
                return cached.Addresses;

            if (!useSyncDns)
            {
                // Stale-while-revalidate: refresh in background and immediately return last known IPs.
                TriggerBackgroundDnsRefresh(host, dnsResolver);
                return cached.Addresses;
            }
        }

        if (!useSyncDns)
        {
            TriggerBackgroundDnsRefresh(host, dnsResolver);
            return Array.Empty<IPAddress>();
        }

        var resolver = dnsResolver ?? ResolveHostAddressesWithTimeout;
        IPAddress[]? resolved = null;
        try
        {
            resolved = resolver(host);
        }
        catch
        {
            // Ignore DNS failure; fail open so game traffic isn't stalled.
        }

        return UpdateDnsCache(host, resolved);
    }

    private IPAddress[] UpdateDnsCache(string host, IPAddress[]? resolved)
    {
        var now = UtcNowProvider();
        if (resolved is { Length: > 0 })
        {
            _dnsCache[host] = (now.Add(DnsCacheTtl), resolved);
            return resolved;
        }

        var retryAt = now.Add(DnsFailureRetryTtl);
        var updated = _dnsCache.AddOrUpdate(
            host,
            static (_, retry) => (retry, Array.Empty<IPAddress>()),
            static (_, existing, retry) => existing.Addresses.Length > 0 ? (retry, existing.Addresses) : (retry, Array.Empty<IPAddress>()),
            retryAt);
        return updated.Addresses;
    }

    private void TriggerBackgroundDnsRefresh(string host, Func<string, IPAddress[]?>? dnsResolver)
    {
        if (!_dnsInFlight.TryAdd(host, 0))
            return;

        _ = Task.Run(async () =>
        {
            try
            {
                IPAddress[]? resolved = null;
                try
                {
                    if (dnsResolver != null)
                    {
                        resolved = dnsResolver(host);
                    }
                    else
                    {
                        using var cts = new CancellationTokenSource(DnsLookupTimeout);
                        resolved = await Dns.GetHostAddressesAsync(host, cts.Token).ConfigureAwait(false);
                    }
                }
                catch
                {
                    // Ignore DNS failure or timeout; fail open.
                }

                UpdateDnsCache(host, resolved);
            }
            finally
            {
                _dnsInFlight.TryRemove(host, out _);
            }
        });
    }

    private static IPAddress[]? ResolveHostAddressesWithTimeout(string host)
    {
        try
        {
            var task = Task.Run(() => Dns.GetHostAddresses(host));
            if (task.Wait(DnsLookupTimeout))
                return task.Result;
        }
        catch
        {
            // Ignore DNS lookup errors.
        }
        return null;
    }

    private static void ParseServerRoutes(string raw, List<ProxyRouteRule> destination)
    {
        if (string.IsNullOrWhiteSpace(raw))
            return;

        foreach (var entry in raw.Split(new[] { ',', ';', '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries))
        {
            var trimmed = entry.Trim();
            var arrowIdx = trimmed.IndexOf("=>", StringComparison.Ordinal);
            if (arrowIdx <= 0)
                continue;

            var matchPart = trimmed[..arrowIdx].Trim();
            var destPart = trimmed[(arrowIdx + 2)..].Trim();
            if (string.IsNullOrEmpty(matchPart) || string.IsNullOrEmpty(destPart))
                continue;

            if (!TryParseHostAndPort(matchPart, out var host, out var port))
                continue;

            string node;
            string? wssOverride = null;
            var pipeIdx = destPart.IndexOf('|');
            if (pipeIdx >= 0)
            {
                node = destPart[..pipeIdx].Trim();
                wssOverride = destPart[(pipeIdx + 1)..].Trim();
                if (string.IsNullOrEmpty(wssOverride))
                    wssOverride = null;
            }
            else
            {
                node = destPart;
            }

            if (string.IsNullOrEmpty(node))
                continue;

            destination.Add(new ProxyRouteRule(host, port, node, wssOverride));
        }
    }

    private static void ParseTargetServers(string raw, string defaultNode, List<ProxyRouteRule> destination)
    {
        if (string.IsNullOrWhiteSpace(raw))
            return;

        foreach (var entry in raw.Split(new[] { ',', ';', '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries))
        {
            if (TryParseHostAndPort(entry.Trim(), out var host, out var port))
                destination.Add(new ProxyRouteRule(host, port, defaultNode, null));
        }
    }

    private static bool TryParseHostAndPort(string raw, out string host, out ushort? port)
    {
        host = string.Empty;
        port = null;
        if (string.IsNullOrWhiteSpace(raw))
            return false;

        var s = raw.Trim();
        if (Uri.TryCreate(s, UriKind.Absolute, out var uri) &&
            (uri.Scheme.Equals("http", StringComparison.OrdinalIgnoreCase) ||
             uri.Scheme.Equals("https", StringComparison.OrdinalIgnoreCase)))
        {
            host = NormalizeHost(uri.Host);
            return !string.IsNullOrEmpty(host);
        }

        // Bracketed IPv6: [::1] or [::1]:22023
        if (s.StartsWith("[", StringComparison.Ordinal))
        {
            var closeIdx = s.IndexOf(']');
            if (closeIdx <= 1)
                return false;
            var ipv6 = s[1..closeIdx];
            if (closeIdx + 1 < s.Length && s[closeIdx + 1] == ':')
            {
                if (!ushort.TryParse(s[(closeIdx + 2)..], out var parsedPort))
                    return false;
                port = parsedPort;
            }
            host = NormalizeHost(ipv6);
            return !string.IsNullOrEmpty(host);
        }

        // Single colon => host:port (multiple colons => raw IPv6 without port)
        var firstColon = s.IndexOf(':');
        if (firstColon > 0 && s.LastIndexOf(':') == firstColon)
        {
            var hostPart = s[..firstColon];
            var portPart = s[(firstColon + 1)..];
            if (ushort.TryParse(portPart, out var parsedPort))
            {
                host = NormalizeHost(hostPart);
                port = parsedPort;
                return !string.IsNullOrEmpty(host);
            }
        }

        host = NormalizeHost(s);
        return !string.IsNullOrEmpty(host);
    }

    public static string NormalizeHost(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
            return string.Empty;

        var s = raw.Trim();
        if (Uri.TryCreate(s, UriKind.Absolute, out var uri) && !string.IsNullOrEmpty(uri.Host))
            s = uri.Host;

        if (s.StartsWith("[", StringComparison.Ordinal) && s.EndsWith("]", StringComparison.Ordinal) && s.Length > 2)
            s = s[1..^1];

        // Strip trailing path if someone pasted host/path without scheme
        var slashIdx = s.IndexOf('/');
        if (slashIdx >= 0)
            s = s[..slashIdx];

        if (IPAddress.TryParse(s, out var ip))
            return ip.IsIPv4MappedToIPv6 ? ip.MapToIPv4().ToString() : ip.ToString();

        return s.TrimEnd('.').ToLowerInvariant();
    }

    public static bool IsLoopbackHost(string normalizedHost)
    {
        if (normalizedHost.Equals("localhost", StringComparison.OrdinalIgnoreCase))
            return true;
        if (IPAddress.TryParse(normalizedHost, out var ip))
            return IPAddress.IsLoopback(ip);
        return false;
    }
}
