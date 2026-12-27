using AUProxy.Core.Diagnostics;
using Xunit;

namespace AUProxy.Tests;

public sealed class DisconnectDetectorTests
{
    [Theory]
    [InlineData(8, "Custom", "Sent 6 pings that the remote has not responded to.")]
    [InlineData(215, "ClientTimeout", "")]
    [InlineData(8, "Custom", "DTLS negotiation failed")]
    [InlineData(17, "Error", "Failed to connect to server (timeout)")]
    [InlineData(17, "Error", "")]
    [InlineData(255, "Unknown", "连接超时，服务器未响应")]
    public void IsUdpTimeoutDisconnect_ReturnsTrueForNetworkTimeouts(int code, string reasonName, string customMessage)
    {
        Assert.True(DisconnectReasonDetector.IsUdpTimeoutDisconnect(code, reasonName, customMessage));
    }

    [Theory]
    [InlineData(0, "ExitGame", "")]
    [InlineData(1, "GameFull", "Game is full")]
    [InlineData(2, "GameStarted", "")]
    [InlineData(5, "IncorrectVersion", "")]
    [InlineData(6, "Banned", "You were banned")]
    [InlineData(7, "Kicked", "Kicked by host")]
    [InlineData(10, "Hacking", "")]
    [InlineData(208, "IntentionalLeaving", "")]
    [InlineData(104, "LobbyInactivity", "")]
    [InlineData(8, "Custom", "Host ended the lobby normally")]
    public void IsUdpTimeoutDisconnect_ReturnsFalseForNonTimeoutReasons(int code, string reasonName, string customMessage)
    {
        Assert.False(DisconnectReasonDetector.IsUdpTimeoutDisconnect(code, reasonName, customMessage));
    }
}
