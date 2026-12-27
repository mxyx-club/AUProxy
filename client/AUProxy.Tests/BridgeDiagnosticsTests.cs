using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using AUProxy.Core.Transport;
using Xunit;

namespace AUProxy.Tests;

public sealed class BridgeDiagnosticsTests
{
    [Fact]
    public void FormatExceptionChain_IncludesWebSocketHttpAndSocketDetails()
    {
        var socketEx = new SocketException((int)SocketError.TimedOut);
        var httpEx = new HttpRequestException("Response status code does not indicate success: 401.", socketEx, HttpStatusCode.Unauthorized);
        var wsEx = new WebSocketException(WebSocketError.Faulted, "Unable to connect to the remote server", httpEx);

        var formatted = LocalUdpWssBridge.FormatExceptionChain(wsEx);

        Assert.Contains("WebSocketException: Unable to connect to the remote server", formatted);
        Assert.Contains("WebSocketError=Faulted", formatted);
        Assert.Contains("NativeError=", formatted);
        Assert.Contains("HttpRequestException:", formatted);
        Assert.Contains("HttpStatus=401 (Unauthorized)", formatted);
        Assert.Contains("SocketException:", formatted);
        Assert.Contains("SocketError=TimedOut", formatted);
        Assert.Contains(" -> ", formatted);
    }

    [Fact]
    public void FormatExceptionChain_FlattensAggregateExceptionAndRemovesNewlines()
    {
        var agg = new AggregateException(
            new IOException("line1\r\nline2"),
            new SocketException((int)SocketError.ConnectionRefused));

        var formatted = LocalUdpWssBridge.FormatExceptionChain(agg);

        Assert.DoesNotContain("\r", formatted);
        Assert.DoesNotContain("\n", formatted);
        Assert.Contains("IOException: line1  line2", formatted);
        Assert.Contains("SocketError=ConnectionRefused", formatted);
    }
}
