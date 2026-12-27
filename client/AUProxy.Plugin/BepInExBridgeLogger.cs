using AUProxy.Core.Transport;
using BepInEx.Logging;

namespace AUProxy.Plugin;

internal sealed class BepInExBridgeLogger : IBridgeLogger
{
    private readonly ManualLogSource _log;

    public BepInExBridgeLogger(ManualLogSource log)
    {
        _log = log;
    }

    public void Info(string message) => _log.LogInfo(message);
    public void Warn(string message) => _log.LogWarning(message);
    public void Error(string message) => _log.LogError(message);
}
