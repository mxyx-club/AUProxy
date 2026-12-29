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
/// Zero-copy decoded frame view referencing the caller's backing buffer.
/// Deliberately a regular readonly struct (not ref struct) so it can cross await boundaries.
/// </summary>
public readonly struct TunnelFrameSlice
{
    public FrameType Type { get; init; }
    public uint Seq { get; init; }
    public uint Ack { get; init; }
    public byte Flags { get; init; }
    public byte Reason { get; init; }
    public ReadOnlyMemory<byte> Payload { get; init; }
}

/// <summary>
/// AUProxy v1 big-endian binary framing over WebSocket BinaryMessage.
/// Byte-for-byte compatible with server/internal/protocol/frame.go.
/// </summary>
public static class TunnelProtocol
{
    public const string ProtocolVersion = "1";
    public const byte WelcomeFlagResumed = 0x01;

    public const byte CloseReasonNormal = 0;
    public const byte CloseReasonResumeIncomplete = 2;
    public const byte CloseReasonSessionMismatch = 3;
    public const byte CloseReasonServerShutdown = 4;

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
        var requiredLen = GetEncodedLength(frame.Type, frame.Seq, payload.Length);
        var buffer = new byte[requiredLen];
        EncodeTo(buffer, frame.Type, frame.Seq, frame.Ack, frame.Flags, frame.Reason, payload);
        return buffer;
    }

    public static int EncodeTo(Span<byte> destination, in TunnelFrame frame)
    {
        var payload = frame.Payload ?? Array.Empty<byte>();
        return EncodeTo(destination, frame.Type, frame.Seq, frame.Ack, frame.Flags, frame.Reason, payload);
    }

    public static int EncodeTo(
        Span<byte> destination,
        FrameType type,
        uint seq,
        uint ack,
        byte flags,
        byte reason,
        ReadOnlySpan<byte> payload)
    {
        var requiredLen = GetEncodedLength(type, seq, payload.Length);
        if (destination.Length < requiredLen)
            throw new ArgumentException($"Destination buffer too small (need {requiredLen}, got {destination.Length}).", nameof(destination));

        switch (type)
        {
            case FrameType.DataSequenced:
                destination[0] = (byte)FrameType.DataSequenced;
                BinaryPrimitives.WriteUInt32BigEndian(destination.Slice(1, 4), seq);
                BinaryPrimitives.WriteUInt32BigEndian(destination.Slice(5, 4), ack);
                payload.CopyTo(destination.Slice(HeaderLenSequenced));
                return requiredLen;

            case FrameType.DataUnreliable:
                destination[0] = (byte)FrameType.DataUnreliable;
                BinaryPrimitives.WriteUInt32BigEndian(destination.Slice(1, 4), ack);
                payload.CopyTo(destination.Slice(HeaderLenUnreliable));
                return requiredLen;

            case FrameType.Ack:
                destination[0] = (byte)FrameType.Ack;
                BinaryPrimitives.WriteUInt32BigEndian(destination.Slice(1, 4), ack);
                return requiredLen;

            case FrameType.Welcome:
                destination[0] = (byte)FrameType.Welcome;
                destination[1] = flags;
                BinaryPrimitives.WriteUInt32BigEndian(destination.Slice(2, 4), ack);
                return requiredLen;

            case FrameType.Close:
                destination[0] = (byte)FrameType.Close;
                destination[1] = reason;
                if (payload.Length > 0)
                    payload.CopyTo(destination.Slice(HeaderLenClose));
                return requiredLen;

            default:
                throw new ArgumentException($"Unknown frame type: 0x{(byte)type:X2}", nameof(type));
        }
    }

    private static int GetEncodedLength(FrameType type, uint seq, int payloadLength)
    {
        switch (type)
        {
            case FrameType.DataSequenced:
                if (seq == 0)
                    throw new ArgumentException("Sequenced frame must have Seq >= 1.", nameof(seq));
                if (payloadLength == 0)
                    throw new ArgumentException("Data frame payload must not be empty.", nameof(payloadLength));
                if (payloadLength > MaxUdpPayloadSize)
                    throw new ArgumentException($"UDP payload exceeds {MaxUdpPayloadSize} bytes.", nameof(payloadLength));
                return HeaderLenSequenced + payloadLength;

            case FrameType.DataUnreliable:
                if (payloadLength == 0)
                    throw new ArgumentException("Data frame payload must not be empty.", nameof(payloadLength));
                if (payloadLength > MaxUdpPayloadSize)
                    throw new ArgumentException($"UDP payload exceeds {MaxUdpPayloadSize} bytes.", nameof(payloadLength));
                return HeaderLenUnreliable + payloadLength;

            case FrameType.Ack:
                return LenAck;

            case FrameType.Welcome:
                return LenWelcome;

            case FrameType.Close:
                if (HeaderLenClose + payloadLength > MaxWsFrameSize)
                    throw new ArgumentException($"CLOSE frame exceeds {MaxWsFrameSize} bytes.", nameof(payloadLength));
                return HeaderLenClose + payloadLength;

            default:
                throw new ArgumentException($"Unknown frame type: 0x{(byte)type:X2}", nameof(type));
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

    public static TunnelFrameSlice DecodeSlice(ReadOnlyMemory<byte> raw)
    {
        var span = raw.Span;
        if (span.Length == 0)
            throw new InvalidDataException("Frame is empty.");
        if (span.Length > MaxWsFrameSize)
            throw new InvalidDataException($"Frame exceeds maximum size ({MaxWsFrameSize}).");

        var type = (FrameType)span[0];
        switch (type)
        {
            case FrameType.DataSequenced:
                if (span.Length < HeaderLenSequenced)
                    throw new InvalidDataException("Sequenced frame header truncated.");
                if (span.Length == HeaderLenSequenced)
                    throw new InvalidDataException("Sequenced frame payload is empty.");
                var seq = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(1, 4));
                if (seq == 0)
                    throw new InvalidDataException("Sequenced frame must have seq >= 1.");
                var seqPayloadLen = span.Length - HeaderLenSequenced;
                if (seqPayloadLen > MaxUdpPayloadSize)
                    throw new InvalidDataException("Sequenced frame payload exceeds max UDP size.");
                return new TunnelFrameSlice
                {
                    Type = FrameType.DataSequenced,
                    Seq = seq,
                    Ack = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(5, 4)),
                    Payload = raw.Slice(HeaderLenSequenced),
                };

            case FrameType.DataUnreliable:
                if (span.Length < HeaderLenUnreliable)
                    throw new InvalidDataException("Unreliable frame header truncated.");
                if (span.Length == HeaderLenUnreliable)
                    throw new InvalidDataException("Unreliable frame payload is empty.");
                var unrelPayloadLen = span.Length - HeaderLenUnreliable;
                if (unrelPayloadLen > MaxUdpPayloadSize)
                    throw new InvalidDataException("Unreliable frame payload exceeds max UDP size.");
                return new TunnelFrameSlice
                {
                    Type = FrameType.DataUnreliable,
                    Ack = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(1, 4)),
                    Payload = raw.Slice(HeaderLenUnreliable),
                };

            case FrameType.Ack:
                if (span.Length != LenAck)
                    throw new InvalidDataException($"ACK frame expected {LenAck} bytes, got {span.Length}.");
                return new TunnelFrameSlice
                {
                    Type = FrameType.Ack,
                    Ack = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(1, 4)),
                    Payload = ReadOnlyMemory<byte>.Empty,
                };

            case FrameType.Welcome:
                if (span.Length != LenWelcome)
                    throw new InvalidDataException($"WELCOME frame expected {LenWelcome} bytes, got {span.Length}.");
                return new TunnelFrameSlice
                {
                    Type = FrameType.Welcome,
                    Flags = span[1],
                    Ack = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(2, 4)),
                    Payload = ReadOnlyMemory<byte>.Empty,
                };

            case FrameType.Close:
                if (span.Length < HeaderLenClose)
                    throw new InvalidDataException("CLOSE frame truncated.");
                return new TunnelFrameSlice
                {
                    Type = FrameType.Close,
                    Reason = span[1],
                    Payload = span.Length > HeaderLenClose ? raw.Slice(HeaderLenClose) : ReadOnlyMemory<byte>.Empty,
                };

            default:
                throw new InvalidDataException($"Unknown frame type: 0x{span[0]:X2}");
        }
    }
}
