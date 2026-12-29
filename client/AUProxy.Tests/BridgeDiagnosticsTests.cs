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

    [Fact]
    public void IsPermanentHandshakeError_HandlesHttpAndLocalizedWebSocket410()
    {
        Assert.True(LocalUdpWssBridge.IsPermanentHandshakeError(
            new HttpRequestException("gone", null, HttpStatusCode.Gone)));
        Assert.True(LocalUdpWssBridge.IsPermanentHandshakeError(
            new HttpRequestException("bad", null, HttpStatusCode.BadRequest)));
        Assert.True(LocalUdpWssBridge.IsPermanentHandshakeError(
            new HttpRequestException("unauth", null, HttpStatusCode.Unauthorized)));
        Assert.True(LocalUdpWssBridge.IsPermanentHandshakeError(
            new HttpRequestException("forbid", null, HttpStatusCode.Forbidden)));

        Assert.True(LocalUdpWssBridge.IsPermanentHandshakeError(
            new WebSocketException(WebSocketError.NotAWebSocket, "The server returned status code '410' when status code '101' was expected.")));
        Assert.True(LocalUdpWssBridge.IsPermanentHandshakeError(
            new WebSocketException(WebSocketError.NotAWebSocket, "服务器返回了状态代码“410”，而应返回状态代码“101”。")));
        Assert.True(LocalUdpWssBridge.IsPermanentHandshakeError(
            new AggregateException(new WebSocketException(WebSocketError.NotAWebSocket, "status 410"))));

        Assert.False(LocalUdpWssBridge.IsPermanentHandshakeError(
            new HttpRequestException("too many", null, HttpStatusCode.TooManyRequests)));
        Assert.False(LocalUdpWssBridge.IsPermanentHandshakeError(
            new HttpRequestException("draining", null, HttpStatusCode.ServiceUnavailable)));
        Assert.True(LocalUdpWssBridge.IsPermanentHandshakeError(
            new HttpRequestException("draining", null, HttpStatusCode.ServiceUnavailable), isReconnect: true));
        Assert.False(LocalUdpWssBridge.IsPermanentHandshakeError(
            new WebSocketException(WebSocketError.NotAWebSocket, "The server returned status code '503' when status code '101' was expected."), isReconnect: false));
        Assert.True(LocalUdpWssBridge.IsPermanentHandshakeError(
            new WebSocketException(WebSocketError.NotAWebSocket, "The server returned status code '503' when status code '101' was expected."), isReconnect: true));
        Assert.True(LocalUdpWssBridge.IsPermanentHandshakeError(
            new WebSocketException(WebSocketError.NotAWebSocket, "服务器返回了状态代码“503”，而应返回状态代码“101”。"), isReconnect: true));
        Assert.False(LocalUdpWssBridge.IsPermanentHandshakeError(new TimeoutException("timed out")));
        Assert.False(LocalUdpWssBridge.IsPermanentHandshakeError(
            new WebSocketException(WebSocketError.ConnectionClosedPrematurely, "status 410 mentioned unexpectedly")));
    }
}
