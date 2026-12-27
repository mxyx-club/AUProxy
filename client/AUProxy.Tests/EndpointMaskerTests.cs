using AUProxy.Core.Config;
using Xunit;

namespace AUProxy.Tests;

public sealed class EndpointMaskerTests
{
    [Fact]
    public void MaskWssUrl_MasksIpv4CustomPortAndStripsQueryAndUserInfo()
    {
        Assert.Equal(
            "wss://203.***.***.39:****/ws-tunnel",
            EndpointMasker.MaskWssUrl("wss://203.0.113.39:8443/ws-tunnel"));

        Assert.Equal(
            "wss://203.***.***.39/ws-tunnel",
            EndpointMasker.MaskWssUrl("wss://203.0.113.39:443/ws-tunnel"));

        Assert.Equal(
            "wss://a*.e***.com:****/ws-tunnel",
            EndpointMasker.MaskWssUrl("wss://user:secret@au.example.com:8443/ws-tunnel?token=abc#frag"));
    }

    [Fact]
    public void MaskWssUrl_MasksNestedPathsAndIpv6()
    {
        Assert.Equal(
            "wss://a*.e***.com/ws-tunnel/***",
            EndpointMasker.MaskWssUrl("wss://au.example.com/ws-tunnel/secret-subpath"));

        Assert.Equal(
            "wss://[2001:***:7334]:****/ws-tunnel",
            EndpointMasker.MaskWssUrl("wss://[2001:db8:85a3::8a2e:370:7334]:8443/ws-tunnel"));
    }

    [Fact]
    public void MaskWssUrl_PreservesLoopbackAndHandlesEmptyOrMalformed()
    {
        Assert.Equal(EndpointMasker.UnconfiguredWssText, EndpointMasker.MaskWssUrl(""));
        Assert.Equal(EndpointMasker.UnconfiguredWssText, EndpointMasker.MaskWssUrl("   "));
        Assert.Equal("ws://127.0.0.1:22024/ws-tunnel", EndpointMasker.MaskWssUrl("ws://127.0.0.1:22024/ws-tunnel"));
        Assert.Equal("203.***.***.39:****", EndpointMasker.MaskWssUrl("203.0.113.39:8443"));
    }

    [Fact]
    public void MaskTargetServers_MasksMultipleEntriesAndPorts()
    {
        var masked = EndpointMasker.MaskTargetServers("203.0.113.39:22023, au.example.com, hk.priv.example.co.uk:22025");
        Assert.Equal("203.***.***.39:****, a*.e***.com, h*.p***.e***.c*.uk:****", masked);
    }

    [Fact]
    public void MaskServerRoutes_PreservesNodeAliasAndMasksEndpoints()
    {
        var masked = EndpointMasker.MaskServerRoutes(
            "203.0.113.39:22023=>hk, au.example.com=>sg|wss://198.51.100.22:8443/ws-tunnel?k=1");
        Assert.Equal(
            "203.***.***.39:****=>hk, a*.e***.com=>sg|wss://198.***.***.22:****/ws-tunnel",
            masked);
    }

    [Fact]
    public void MaskTargetsDisplay_CombinesTargetsAndRoutesOrReturnsFallback()
    {
        Assert.Equal(
            EndpointMasker.UnconfiguredTargetsText,
            EndpointMasker.MaskTargetsDisplay("", "  "));

        Assert.Equal(
            "203.***.***.39, a*.e***.com=>hk",
            EndpointMasker.MaskTargetsDisplay("203.0.113.39", "au.example.com=>hk"));
    }

    [Fact]
    public void MaskHost_HandlesSingleLabelAndBracketedIpv6()
    {
        Assert.Equal("i***", EndpointMasker.MaskHost("impostor-srv"));
        Assert.Equal("a*", EndpointMasker.MaskHost("au"));
        Assert.Equal("localhost", EndpointMasker.MaskHost("localhost"));
        Assert.Equal("[2001:***:1]:****", EndpointMasker.MaskHostSpec("[2001:db8::1]:22023"));
    }
}
