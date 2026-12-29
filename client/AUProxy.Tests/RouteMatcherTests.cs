using System.Net;
using AUProxy.Core.Config;
using Xunit;

namespace AUProxy.Tests;

public sealed class RouteMatcherTests
{
    [Fact]
    public void ResolveRoute_MatchesDomainIpPortAndRegionHint()
    {
        var model = new ProxyConfigModel(
            wssUrl: "wss://relay.example.com/ws-tunnel",
            defaultNode: "default",
            serverRoutesRaw: "hk.example.com=>hk,us.example.com:22023=>us|wss://us-relay.example.com/ws",
            targetServersRaw: "private.example.com,203.0.113.50:22025");

        // Exact domain route
        var hk = model.ResolveRoute("hk.example.com", 22023);
        Assert.NotNull(hk);
        Assert.Equal("hk", hk!.Node);
        Assert.Equal("wss://relay.example.com/ws-tunnel", hk.WssUrl);

        // Domain + port + WSS override
        var us = model.ResolveRoute("us.example.com", 22023);
        Assert.NotNull(us);
        Assert.Equal("us", us!.Node);
        Assert.Equal("wss://us-relay.example.com/ws", us.WssUrl);

        // Wrong port does not match port-specific rule
        Assert.Null(model.ResolveRoute("us.example.com", 22099));

        // TargetServers IP+port
        var ipMatch = model.ResolveRoute("203.0.113.50", 22025);
        Assert.NotNull(ipMatch);
        Assert.Equal("default", ipMatch!.Node);

        // Raw IP matched via region host hint (e.g. HTTP Matchmaker returned IP)
        var viaHint = model.ResolveRoute("198.51.100.42", 22023, regionHostHint: "https://hk.example.com:9443/api");
        Assert.NotNull(viaHint);
        Assert.Equal("hk", viaHint!.Node);

        // Region host hint respects port-specific rules
        var viaHintPortMatch = model.ResolveRoute("198.51.100.42", 22023, regionHostHint: "us.example.com");
        Assert.NotNull(viaHintPortMatch);
        Assert.Equal("us", viaHintPortMatch!.Node);
        Assert.Null(model.ResolveRoute("198.51.100.42", 22099, regionHostHint: "us.example.com"));

        // Raw IP matched via DNS resolver for configured domain
        var viaDns = model.ResolveRoute(
            "198.51.100.77",
            22023,
            dnsResolver: host => host == "private.example.com" ? new[] { IPAddress.Parse("198.51.100.77") } : null);
        Assert.NotNull(viaDns);
        Assert.Equal("default", viaDns!.Node);
    }

    [Fact]
    public void ResolveRoute_IgnoresOfficialServersAndLoopback()
    {
        var model = new ProxyConfigModel(
            wssUrl: "wss://relay.example.com/ws-tunnel",
            targetServersRaw: "private.example.com");

        Assert.Null(model.ResolveRoute("matchmaker.among.us", 22023));
        Assert.Null(model.ResolveRoute("127.0.0.1", 22023));
        Assert.Null(model.ResolveRoute("::1", 22023));
        Assert.Null(model.ResolveRoute("localhost", 22023));
    }

    [Fact]
    public void BuildTunnelUri_PreservesExistingQueryAndUpdatesParams()
    {
        var route = new ResolvedRoute("hk.example.com", 22023, "hk", "wss://relay.example.com/ws-tunnel?env=prod&node=old");
        var uri = ProxyConfigModel.BuildTunnelUri(route, "abc123", 42);

        Assert.Equal("wss", uri.Scheme);
        Assert.Contains("env=prod", uri.Query);
        Assert.Contains("node=hk", uri.Query);
        Assert.Contains("sid=abc123", uri.Query);
        Assert.Contains("last_ack=42", uri.Query);
        Assert.DoesNotContain("node=old", uri.Query);
        Assert.DoesNotContain("resume=", uri.Query);

        var resumeRoute = new ResolvedRoute("hk.example.com", 22023, "hk", "wss://relay.example.com/ws-tunnel?env=prod&resume=0");
        var resumeUri = ProxyConfigModel.BuildTunnelUri(resumeRoute, "abc123", 42, resume: true);
        Assert.Contains("env=prod", resumeUri.Query);
        Assert.Contains("resume=1", resumeUri.Query);
        Assert.DoesNotContain("resume=0", resumeUri.Query);
    }

    [Fact]
    public async Task ResolveRoute_AsyncDnsNeverBlocksCaller_ThenMatchesOnceWarmed()
    {
        var model = new ProxyConfigModel(
            wssUrl: "wss://relay.example.com/ws-tunnel",
            targetServersRaw: "private.example.com");

        var gate = new ManualResetEventSlim(false);
        IPAddress[]? BlockingResolver(string host)
        {
            gate.Wait(TimeSpan.FromSeconds(5));
            return new[] { IPAddress.Parse("198.51.100.88") };
        }

        var sw = System.Diagnostics.Stopwatch.StartNew();
        var initial = model.ResolveRoute("198.51.100.88", 22023, dnsResolver: BlockingResolver, allowSyncDns: false);
        sw.Stop();

        Assert.Null(initial);
        Assert.True(sw.ElapsedMilliseconds < 200, $"Expected non-blocking ResolveRoute, took {sw.ElapsedMilliseconds}ms");

        gate.Set();
        var deadline = DateTime.UtcNow.AddSeconds(2);
        ResolvedRoute? warmed = null;
        while (DateTime.UtcNow < deadline)
        {
            warmed = model.ResolveRoute("198.51.100.88", 22023, dnsResolver: BlockingResolver, allowSyncDns: false);
            if (warmed != null)
                break;
            await Task.Delay(20);
        }

        Assert.NotNull(warmed);
        Assert.Equal("default", warmed!.Node);
    }

    [Fact]
    public async Task ResolveRoute_DnsRefreshFailure_PreservesLastKnownGoodCache()
    {
        var now = new DateTime(2026, 12, 29, 0, 0, 0, DateTimeKind.Utc);
        var model = new ProxyConfigModel(
            wssUrl: "wss://relay.example.com/ws-tunnel",
            targetServersRaw: "private.example.com")
        {
            UtcNowProvider = () => now,
        };

        var shouldFail = false;
        var calls = 0;
        var currentIp = IPAddress.Parse("198.51.100.55");
        IPAddress[]? Resolver(string host)
        {
            Interlocked.Increment(ref calls);
            if (shouldFail)
                return null;
            return new[] { currentIp };
        }

        // Initial sync population succeeds.
        Assert.NotNull(model.ResolveRoute("198.51.100.55", 22023, dnsResolver: Resolver, allowSyncDns: true));
        Assert.Equal(1, Volatile.Read(ref calls));

        // Expire cache and simulate sync failure -> must retain last known good IP.
        shouldFail = true;
        now = now.AddSeconds(61);
        Assert.NotNull(model.ResolveRoute("198.51.100.55", 22023, dnsResolver: Resolver, allowSyncDns: true));
        Assert.Equal(2, Volatile.Read(ref calls));

        // Within 10s retry backoff, must NOT call resolver again.
        now = now.AddSeconds(5);
        Assert.NotNull(model.ResolveRoute("198.51.100.55", 22023, dnsResolver: Resolver, allowSyncDns: true));
        Assert.Equal(2, Volatile.Read(ref calls));

        // Expire retry window and simulate async failure -> must still retain last known good IP.
        now = now.AddSeconds(6);
        Assert.NotNull(model.ResolveRoute("198.51.100.55", 22023, dnsResolver: Resolver, allowSyncDns: false));
        var deadline = DateTime.UtcNow.AddSeconds(2);
        while (DateTime.UtcNow < deadline && Volatile.Read(ref calls) < 3)
            await Task.Delay(15);
        Assert.Equal(3, Volatile.Read(ref calls));
        Assert.NotNull(model.ResolveRoute("198.51.100.55", 22023, dnsResolver: Resolver, allowSyncDns: false));

        // Recover DNS with a new IP after retry backoff expires.
        shouldFail = false;
        currentIp = IPAddress.Parse("198.51.100.66");
        now = now.AddSeconds(11);
        Assert.NotNull(model.ResolveRoute("198.51.100.66", 22023, dnsResolver: Resolver, allowSyncDns: true));
        Assert.Equal(4, Volatile.Read(ref calls));
    }

    [Fact]
    public void ResolveRoute_DnsFallback_PrefersPortSpecificRuleOverEarlierHostOnlyRule()
    {
        var model = new ProxyConfigModel(
            wssUrl: "wss://relay.example.com/ws-tunnel",
            serverRoutesRaw: "game.example.com=>general,game.example.com:22025=>port-specific");

        IPAddress[]? Resolver(string host) => new[] { IPAddress.Parse("198.51.100.90") };

        var specific = model.ResolveRoute("198.51.100.90", 22025, dnsResolver: Resolver, allowSyncDns: true);
        Assert.NotNull(specific);
        Assert.Equal("port-specific", specific!.Node);

        var general = model.ResolveRoute("198.51.100.90", 22023, dnsResolver: Resolver, allowSyncDns: true);
        Assert.NotNull(general);
        Assert.Equal("general", general!.Node);
    }

    [Fact]
    public async Task PrewarmDnsCache_AlsoWarmsWssRelayHosts()
    {
        var model = new ProxyConfigModel(
            wssUrl: "wss://relay-main.example.com/ws-tunnel",
            serverRoutesRaw: "game.example.com=>hk|wss://relay-hk.example.com:8443/ws",
            targetServersRaw: "private.example.com");

        var resolvedHosts = new System.Collections.Concurrent.ConcurrentBag<string>();
        model.PrewarmDnsCache(host =>
        {
            resolvedHosts.Add(host);
            return new[] { IPAddress.Parse("198.51.100.10") };
        });

        var deadline = DateTime.UtcNow.AddSeconds(2);
        while (DateTime.UtcNow < deadline && resolvedHosts.Count < 4)
            await Task.Delay(20);

        Assert.Contains("relay-main.example.com", resolvedHosts);
        Assert.Contains("relay-hk.example.com", resolvedHosts);
        Assert.Contains("game.example.com", resolvedHosts);
        Assert.Contains("private.example.com", resolvedHosts);
    }
}
