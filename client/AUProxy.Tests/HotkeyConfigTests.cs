using AUProxy.Core.Config;
using Xunit;

namespace AUProxy.Tests;

public sealed class HotkeyConfigTests
{
    [Theory]
    [InlineData("F1", "F1", 1)]
    [InlineData("f9", "F9", 9)]
    [InlineData(" f12 ", "F12", 12)]
    [InlineData("F5", "F5", 5)]
    public void TryNormalizeFunctionKey_AcceptsValidKeys(string raw, string expectedNorm, int expectedNum)
    {
        Assert.True(HotkeyConfig.TryNormalizeFunctionKey(raw, out var norm, out var num));
        Assert.Equal(expectedNorm, norm);
        Assert.Equal(expectedNum, num);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("F0")]
    [InlineData("F13")]
    [InlineData("Ctrl+F9")]
    [InlineData("Space")]
    public void TryNormalizeFunctionKey_RejectsInvalidAndFallsBackToF9(string? raw)
    {
        Assert.False(HotkeyConfig.TryNormalizeFunctionKey(raw, out _, out _));
        Assert.Equal("F9", HotkeyConfig.NormalizeOrDefault(raw));
    }

    [Fact]
    public void StepHotkey_CyclesWithWrapAround()
    {
        Assert.Equal("F10", HotkeyConfig.StepHotkey("F9", 1));
        Assert.Equal("F1", HotkeyConfig.StepHotkey("F12", 1));
        Assert.Equal("F12", HotkeyConfig.StepHotkey("F1", -1));
        Assert.Equal("F10", HotkeyConfig.StepHotkey("invalid", 1));
    }
}
