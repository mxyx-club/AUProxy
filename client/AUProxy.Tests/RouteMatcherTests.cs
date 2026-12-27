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
    }
}
