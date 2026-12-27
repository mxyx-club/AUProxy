namespace AUProxy.Core.Config;

public sealed record ProxyRouteRule(
    string Host,
    ushort? Port,
    string Node,
    string? WssUrlOverride);

public sealed record ResolvedRoute(
    string OriginalAddress,
    ushort OriginalPort,
    string Node,
    string WssUrl);
