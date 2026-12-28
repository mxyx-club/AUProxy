using System.Text;
using AUProxy.Core.Protocol;
using Xunit;

namespace AUProxy.Tests;

public sealed class TunnelProtocolTests
{
    [Fact]
    public void RoundTrip_AllFrameTypes()
    {
        var cases = new[]
        {
            new TunnelFrame { Type = FrameType.DataSequenced, Seq = 42, Ack = 17, Payload = new byte[] { 0x01, 0x00, 0xAA, 0xBB } },
            new TunnelFrame { Type = FrameType.DataUnreliable, Ack = 9, Payload = new byte[] { 0x00, 0x01, 0x02 } },
            new TunnelFrame { Type = FrameType.Ack, Ack = 123456, Payload = Array.Empty<byte>() },
            new TunnelFrame { Type = FrameType.Welcome, Flags = TunnelProtocol.WelcomeFlagResumed, Ack = 88, Payload = Array.Empty<byte>() },
            new TunnelFrame { Type = FrameType.Close, Reason = 2, Payload = Encoding.UTF8.GetBytes("bye") },
            new TunnelFrame { Type = FrameType.Close, Reason = 0, Payload = Array.Empty<byte>() },
        };

        foreach (var frame in cases)
        {
            var encoded = TunnelProtocol.Encode(frame);
            var decoded = TunnelProtocol.Decode(encoded);

            Assert.Equal(frame.Type, decoded.Type);
            Assert.Equal(frame.Seq, decoded.Seq);
            Assert.Equal(frame.Ack, decoded.Ack);
            Assert.Equal(frame.Flags, decoded.Flags);
            Assert.Equal(frame.Reason, decoded.Reason);
            Assert.Equal(frame.Payload, decoded.Payload);
        }
    }

    [Fact]
    public void IsHazelUnreliable_ClassifiesCorrectly()
    {
        Assert.True(TunnelProtocol.IsHazelUnreliable(new byte[] { 0x00, 0x01 }));
        Assert.False(TunnelProtocol.IsHazelUnreliable(Array.Empty<byte>()));
        foreach (var option in new byte[] { 0x01, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x16, 0x17 })
        {
            Assert.False(TunnelProtocol.IsHazelUnreliable(new byte[] { option, 0x01 }));
        }
    }

    [Fact]
    public void Decode_RejectsInvalidFrames()
    {
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.Decode(Array.Empty<byte>()));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.Decode(new byte[TunnelProtocol.MaxWsFrameSize + 1]));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.Decode(new byte[] { 0xFF }));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.Decode(new byte[] { (byte)FrameType.DataSequenced, 0, 0, 0, 0, 0, 0, 0, 0, 0x01 }));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.Decode(new byte[] { (byte)FrameType.DataSequenced, 0, 0, 0, 1, 0, 0, 0, 0 }));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.Decode(new byte[] { (byte)FrameType.DataUnreliable, 0, 0, 0, 0 }));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.Decode(new byte[] { (byte)FrameType.Ack, 0, 0 }));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.Decode(new byte[] { (byte)FrameType.Welcome, 0, 0 }));
    }

    [Fact]
    public void Encode_RejectsOversizedPayload()
    {
        var tooBig = new byte[TunnelProtocol.MaxUdpPayloadSize + 1];
        Assert.Throws<ArgumentException>(() => TunnelProtocol.Encode(new TunnelFrame
        {
            Type = FrameType.DataSequenced,
            Seq = 1,
            Payload = tooBig,
        }));
    }

    [Fact]
    public void EncodeTo_And_DecodeSlice_RoundTripAndRejectInvalid()
    {
        var cases = new[]
        {
            new TunnelFrame { Type = FrameType.DataSequenced, Seq = 42, Ack = 17, Payload = new byte[] { 0x01, 0x00, 0xAA, 0xBB } },
            new TunnelFrame { Type = FrameType.DataUnreliable, Ack = 9, Payload = new byte[] { 0x00, 0x01, 0x02 } },
            new TunnelFrame { Type = FrameType.Ack, Ack = 123456, Payload = Array.Empty<byte>() },
            new TunnelFrame { Type = FrameType.Welcome, Flags = TunnelProtocol.WelcomeFlagResumed, Ack = 88, Payload = Array.Empty<byte>() },
            new TunnelFrame { Type = FrameType.Close, Reason = 2, Payload = Encoding.UTF8.GetBytes("bye") },
            new TunnelFrame { Type = FrameType.Close, Reason = 0, Payload = Array.Empty<byte>() },
        };

        var buf = new byte[TunnelProtocol.MaxWsFrameSize];
        foreach (var frame in cases)
        {
            var expected = TunnelProtocol.Encode(frame);
            var written = TunnelProtocol.EncodeTo(buf, frame);
            Assert.Equal(expected.Length, written);
            Assert.Equal(expected, buf.AsSpan(0, written).ToArray());

            var slice = TunnelProtocol.DecodeSlice(buf.AsMemory(0, written));
            Assert.Equal(frame.Type, slice.Type);
            Assert.Equal(frame.Seq, slice.Seq);
            Assert.Equal(frame.Ack, slice.Ack);
            Assert.Equal(frame.Flags, slice.Flags);
            Assert.Equal(frame.Reason, slice.Reason);
            Assert.Equal(frame.Payload, slice.Payload.ToArray());

            Assert.Throws<ArgumentException>(() => TunnelProtocol.EncodeTo(buf.AsSpan(0, written - 1), frame));
        }

        Assert.Throws<InvalidDataException>(() => TunnelProtocol.DecodeSlice(ReadOnlyMemory<byte>.Empty));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.DecodeSlice(new byte[TunnelProtocol.MaxWsFrameSize + 1]));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.DecodeSlice(new byte[] { 0xFF }));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.DecodeSlice(new byte[] { (byte)FrameType.DataSequenced, 0, 0, 0, 0, 0, 0, 0, 0, 0x01 }));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.DecodeSlice(new byte[] { (byte)FrameType.DataSequenced, 0, 0, 0, 1, 0, 0, 0, 0 }));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.DecodeSlice(new byte[] { (byte)FrameType.DataUnreliable, 0, 0, 0, 0 }));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.DecodeSlice(new byte[] { (byte)FrameType.Ack, 0, 0 }));
        Assert.Throws<InvalidDataException>(() => TunnelProtocol.DecodeSlice(new byte[] { (byte)FrameType.Welcome, 0, 0 }));
    }
}
