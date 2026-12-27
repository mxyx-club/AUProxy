namespace AUProxy.Core.Diagnostics;

/// <summary>
/// Classifies Among Us DisconnectReasons and messages to identify UDP timeout,
/// ping loss, or DTLS handshake failures that can be mitigated by the WSS proxy.
/// Numeric values match Among Us DisconnectReasons enum.
/// </summary>
public static class DisconnectReasonDetector
{
    public const int ReasonCustom = 8;
    public const int ReasonError = 17;
    public const int ReasonClientTimeout = 215;
    public const int ReasonUnknown = 255;

    private static readonly HashSet<int> NonNetworkReasonCodes = new()
    {
        0,   // ExitGame
        1,   // GameFull
        2,   // GameStarted
        3,   // GameNotFound
        5,   // IncorrectVersion
        6,   // Banned
        7,   // Kicked
        9,   // InvalidName
        10,  // Hacking
        11,  // NotAuthorized
        12,  // ConnectionLimit
        16,  // Destroy
        18,  // IncorrectGame
        19,  // ServerRequest
        20,  // ServerFull
        21,  // MismatchedVersion
        100, // InternalPlayerMissing
        101, // InternalNonceFailure
        102, // InternalConnectionToken
        103, // PlatformLock
        104, // LobbyInactivity
        105, // MatchmakerInactivity
        106, // InvalidGameOptions
        107, // NoServersAvailable
        108, // QuickmatchDisabled
        109, // TooManyGames
        110, // QuickchatLock
        111, // MatchmakerFull
        112, // Sanctions
        113, // ServerError
        114, // SelfPlatformLock
        115, // DuplicateConnectionDetected
        116, // TooManyRequests
        207, // FocusLostBackground
        208, // IntentionalLeaving
        209, // FocusLost
        210, // NewConnection
        211, // PlatformParentalControlsBlock
        212, // PlatformUserBlock
        213, // PlatformFailedToGetUserBlock
        214, // ServerNotFound
        216, // ErrorAuthNonceFailure
    };

    private static readonly string[] TimeoutIndicators =
    {
        "sent 6 pings",
        "pings that the remote",
        "not responded",
        "did not respond",
        "timed out",
        "timeout",
        "dtls",
        "resend",
        "failed to connect",
        "unable to connect",
        "unreachable",
        "unresponsive",
        "connection lost",
        "ping",
        "超时",
        "未响应",
    };

    public static bool IsUdpTimeoutDisconnect(int disconnectReasonCode, string? reasonName, string? customMessage)
    {
        if (disconnectReasonCode == ReasonClientTimeout)
            return true;

        if (NonNetworkReasonCodes.Contains(disconnectReasonCode))
            return false;

        if (string.Equals(reasonName, "ClientTimeout", StringComparison.OrdinalIgnoreCase))
            return true;

        if (!string.IsNullOrWhiteSpace(customMessage))
        {
            var msg = customMessage;
            foreach (var indicator in TimeoutIndicators)
            {
                if (msg.Contains(indicator, StringComparison.OrdinalIgnoreCase))
                    return true;
            }
            return false;
        }

        // Generic network Error without custom text is commonly a UDP/socket failure.
        return disconnectReasonCode == ReasonError;
    }
}
