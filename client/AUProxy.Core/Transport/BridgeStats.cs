namespace AUProxy.Core.Transport;

public enum BridgeState
{
    Stopped,
    Connecting,
    Connected,
    Reconnecting,
    Failed,
}

public readonly record struct BridgeStats(
    BridgeState State,
    int LocalPort,
    string SessionId,
    long SentSequenced,
    long SentUnreliable,
    long DroppedUnreliable,
    long ReceivedSequenced,
    long ReceivedUnreliable,
    int ReconnectCount,
    int BufferedReplayFrames,
    long EvictedReplayFrames = 0);
