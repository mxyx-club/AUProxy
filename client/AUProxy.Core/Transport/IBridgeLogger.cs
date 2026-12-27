namespace AUProxy.Core.Transport;

public interface IBridgeLogger
{
    void Info(string message);
    void Warn(string message);
    void Error(string message);
}

public sealed class NullBridgeLogger : IBridgeLogger
{
    public static readonly NullBridgeLogger Instance = new();
    public void Info(string message) { }
    public void Warn(string message) { }
    public void Error(string message) { }
}
