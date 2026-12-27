using System.Buffers.Binary;

namespace AUProxy.Core.Protocol;

public enum FrameType : byte
{
    DataSequenced = 0x01,
    DataUnreliable = 0x02,
    Ack = 0x03,
    Welcome = 0x04,
    Close = 0x05,
}

public readonly struct TunnelFrame
{
    public FrameType Type { get; init; }
    public uint Seq { get; init; }
    public uint Ack { get; init; }
    public byte Flags { get; init; }
    public byte Reason { get; init; }
    public byte[] Payload { get; init; }
}

/// <summary>
/// AUProxy v1 big-endian binary framing over WebSocket BinaryMessage.
/// Byte-for-byte compatible with server/internal/protocol/frame.go.
/// </summary>
public static class TunnelProtocol
{
    public const string ProtocolVersion = "1";
    public const byte WelcomeFlagResumed = 0x01;

    public const int MaxUdpPayloadSize = 2048;
    public const int MaxWsFrameSize = 2064;

    public const int HeaderLenSequenced = 9;   // [type:1][seq:4][ack:4]
    public const int HeaderLenUnreliable = 5;  // [type:1][ack:4]
    public const int LenAck = 5;               // [type:1][ack:4]
    public const int LenWelcome = 6;           // [type:1][flags:1][peer_last_seq:4]
    public const int HeaderLenClose = 2;       // [type:1][reason:1]

    /// <summary>
    /// Returns true if the UDP datagram begins with Hazel SendOption.None (0x00).
    /// DTLS records start with 0x14..0x17 and are always treated as sequenced.
    /// </summary>
    public static bool IsHazelUnreliable(ReadOnlySpan<byte> payload)
        => payload.Length > 0 && payload[0] == 0x00;

    public static byte[] Encode(in TunnelFrame frame)
    {
        var payload = frame.Payload ?? Array.Empty<byte>();

        switch (frame.Type)
        {
            case FrameType.DataSequenced:
                if (frame.Seq == 0)
                    throw new ArgumentException("Sequenced frame must have Seq >= 1.", nameof(frame));
                if (payload.Length == 0)
                    throw new ArgumentException("Data frame payload must not be empty.", nameof(frame));
                if (payload.Length > MaxUdpPayloadSize)
                    throw new ArgumentException($"UDP payload exceeds {MaxUdpPayloadSize} bytes.", nameof(frame));

                var seqBuf = new byte[HeaderLenSequenced + payload.Length];
                seqBuf[0] = (byte)FrameType.DataSequenced;
                BinaryPrimitives.WriteUInt32BigEndian(seqBuf.AsSpan(1, 4), frame.Seq);
                BinaryPrimitives.WriteUInt32BigEndian(seqBuf.AsSpan(5, 4), frame.Ack);
                Buffer.BlockCopy(payload, 0, seqBuf, HeaderLenSequenced, payload.Length);
                return seqBuf;

            case FrameType.DataUnreliable:
                if (payload.Length == 0)
                    throw new ArgumentException("Data frame payload must not be empty.", nameof(frame));
                if (payload.Length > MaxUdpPayloadSize)
                    throw new ArgumentException($"UDP payload exceeds {MaxUdpPayloadSize} bytes.", nameof(frame));

                var unrelBuf = new byte[HeaderLenUnreliable + payload.Length];
                unrelBuf[0] = (byte)FrameType.DataUnreliable;
                BinaryPrimitives.WriteUInt32BigEndian(unrelBuf.AsSpan(1, 4), frame.Ack);
                Buffer.BlockCopy(payload, 0, unrelBuf, HeaderLenUnreliable, payload.Length);
                return unrelBuf;

            case FrameType.Ack:
                var ackBuf = new byte[LenAck];
                ackBuf[0] = (byte)FrameType.Ack;
                BinaryPrimitives.WriteUInt32BigEndian(ackBuf.AsSpan(1, 4), frame.Ack);
                return ackBuf;

            case FrameType.Welcome:
                var welcomeBuf = new byte[LenWelcome];
                welcomeBuf[0] = (byte)FrameType.Welcome;
                welcomeBuf[1] = frame.Flags;
                BinaryPrimitives.WriteUInt32BigEndian(welcomeBuf.AsSpan(2, 4), frame.Ack);
                return welcomeBuf;

            case FrameType.Close:
                if (HeaderLenClose + payload.Length > MaxWsFrameSize)
                    throw new ArgumentException($"CLOSE frame exceeds {MaxWsFrameSize} bytes.", nameof(frame));

                var closeBuf = new byte[HeaderLenClose + payload.Length];
                closeBuf[0] = (byte)FrameType.Close;
                closeBuf[1] = frame.Reason;
                if (payload.Length > 0)
                    Buffer.BlockCopy(payload, 0, closeBuf, HeaderLenClose, payload.Length);
                return closeBuf;

            default:
                throw new ArgumentException($"Unknown frame type: 0x{(byte)frame.Type:X2}", nameof(frame));
        }
    }

    public static TunnelFrame Decode(ReadOnlySpan<byte> raw)
    {
        if (raw.Length == 0)
            throw new InvalidDataException("Frame is empty.");
        if (raw.Length > MaxWsFrameSize)
            throw new InvalidDataException($"Frame exceeds maximum size ({MaxWsFrameSize}).");

        var type = (FrameType)raw[0];
        switch (type)
        {
            case FrameType.DataSequenced:
                if (raw.Length < HeaderLenSequenced)
                    throw new InvalidDataException("Sequenced frame header truncated.");
                if (raw.Length == HeaderLenSequenced)
                    throw new InvalidDataException("Sequenced frame payload is empty.");
                var seq = BinaryPrimitives.ReadUInt32BigEndian(raw.Slice(1, 4));
                if (seq == 0)
                    throw new InvalidDataException("Sequenced frame must have seq >= 1.");
                var seqPayloadLen = raw.Length - HeaderLenSequenced;
                if (seqPayloadLen > MaxUdpPayloadSize)
                    throw new InvalidDataException("Sequenced frame payload exceeds max UDP size.");
                return new TunnelFrame
                {
                    Type = FrameType.DataSequenced,
                    Seq = seq,
                    Ack = BinaryPrimitives.ReadUInt32BigEndian(raw.Slice(5, 4)),
                    Payload = raw.Slice(HeaderLenSequenced).ToArray(),
                };

            case FrameType.DataUnreliable:
                if (raw.Length < HeaderLenUnreliable)
                    throw new InvalidDataException("Unreliable frame header truncated.");
                if (raw.Length == HeaderLenUnreliable)
                    throw new InvalidDataException("Unreliable frame payload is empty.");
                var unrelPayloadLen = raw.Length - HeaderLenUnreliable;
                if (unrelPayloadLen > MaxUdpPayloadSize)
                    throw new InvalidDataException("Unreliable frame payload exceeds max UDP size.");
                return new TunnelFrame
                {
                    Type = FrameType.DataUnreliable,
                    Ack = BinaryPrimitives.ReadUInt32BigEndian(raw.Slice(1, 4)),
                    Payload = raw.Slice(HeaderLenUnreliable).ToArray(),
                };

            case FrameType.Ack:
                if (raw.Length != LenAck)
                    throw new InvalidDataException($"ACK frame expected {LenAck} bytes, got {raw.Length}.");
                return new TunnelFrame
                {
                    Type = FrameType.Ack,
                    Ack = BinaryPrimitives.ReadUInt32BigEndian(raw.Slice(1, 4)),
                    Payload = Array.Empty<byte>(),
                };

            case FrameType.Welcome:
                if (raw.Length != LenWelcome)
                    throw new InvalidDataException($"WELCOME frame expected {LenWelcome} bytes, got {raw.Length}.");
                return new TunnelFrame
                {
                    Type = FrameType.Welcome,
                    Flags = raw[1],
                    Ack = BinaryPrimitives.ReadUInt32BigEndian(raw.Slice(2, 4)),
                    Payload = Array.Empty<byte>(),
                };

            case FrameType.Close:
                if (raw.Length < HeaderLenClose)
                    throw new InvalidDataException("CLOSE frame truncated.");
                return new TunnelFrame
                {
                    Type = FrameType.Close,
                    Reason = raw[1],
                    Payload = raw.Length > HeaderLenClose ? raw.Slice(HeaderLenClose).ToArray() : Array.Empty<byte>(),
                };

            default:
                throw new InvalidDataException($"Unknown frame type: 0x{raw[0]:X2}");
        }
    }
}
