package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	// ProtocolVersion is sent in X-Protocol-Version during the WebSocket handshake.
	ProtocolVersion = "1"

	TypeDataSequenced  byte = 0x01
	TypeDataUnreliable byte = 0x02
	TypeAck            byte = 0x03
	TypeWelcome        byte = 0x04
	TypeClose          byte = 0x05

	WelcomeFlagResumed byte = 0x01

	CloseReasonNormal           byte = 0
	CloseReasonResumeIncomplete byte = 2
	CloseReasonSessionMismatch  byte = 3
	CloseReasonServerShutdown   byte = 4

	MaxUdpPayloadSize = 2048
	MaxWsFrameSize    = 2064

	HeaderLenSequenced  = 9 // [type:1][seq:4][ack:4]
	HeaderLenUnreliable = 5 // [type:1][ack:4]
	LenAck              = 5 // [type:1][ack:4]
	LenWelcome          = 6 // [type:1][flags:1][peer_last_seq:4]
	HeaderLenClose      = 2 // [type:1][reason:1]
)

var (
	ErrFrameTooShort   = errors.New("frame too short")
	ErrFrameTooLarge   = errors.New("frame exceeds maximum size")
	ErrPayloadEmpty    = errors.New("data frame payload is empty")
	ErrPayloadTooLarge = errors.New("udp payload exceeds maximum size")
	ErrUnknownType     = errors.New("unknown frame type")
	ErrInvalidSeq      = errors.New("sequenced frame must have seq >= 1")
)

// Frame represents a decoded AUProxy v1 binary WebSocket frame.
type Frame struct {
	Type    byte
	Seq     uint32
	Ack     uint32
	Flags   byte
	Reason  byte
	Payload []byte
}

// IsHazelUnreliable reports whether a UDP datagram begins with Hazel SendOption.None (0x00).
// DTLS records begin with 0x14..0x17 and are therefore always treated as sequenced.
func IsHazelUnreliable(payload []byte) bool {
	return len(payload) > 0 && payload[0] == 0x00
}

func encodedLength(f Frame) (int, error) {
	switch f.Type {
	case TypeDataSequenced:
		if f.Seq == 0 {
			return 0, ErrInvalidSeq
		}
		if len(f.Payload) == 0 {
			return 0, ErrPayloadEmpty
		}
		if len(f.Payload) > MaxUdpPayloadSize {
			return 0, ErrPayloadTooLarge
		}
		return HeaderLenSequenced + len(f.Payload), nil

	case TypeDataUnreliable:
		if len(f.Payload) == 0 {
			return 0, ErrPayloadEmpty
		}
		if len(f.Payload) > MaxUdpPayloadSize {
			return 0, ErrPayloadTooLarge
		}
		return HeaderLenUnreliable + len(f.Payload), nil

	case TypeAck:
		return LenAck, nil

	case TypeWelcome:
		return LenWelcome, nil

	case TypeClose:
		if HeaderLenClose+len(f.Payload) > MaxWsFrameSize {
			return 0, ErrFrameTooLarge
		}
		return HeaderLenClose + len(f.Payload), nil

	default:
		return 0, fmt.Errorf("%w: 0x%02x", ErrUnknownType, f.Type)
	}
}

// EncodeTo serializes a Frame directly into dst without allocating.
// Returns io.ErrShortBuffer if len(dst) is smaller than the encoded frame size.
func EncodeTo(dst []byte, f Frame) (int, error) {
	n, err := encodedLength(f)
	if err != nil {
		return 0, err
	}
	if len(dst) < n {
		return 0, io.ErrShortBuffer
	}

	switch f.Type {
	case TypeDataSequenced:
		dst[0] = TypeDataSequenced
		binary.BigEndian.PutUint32(dst[1:5], f.Seq)
		binary.BigEndian.PutUint32(dst[5:9], f.Ack)
		copy(dst[HeaderLenSequenced:n], f.Payload)
		return n, nil

	case TypeDataUnreliable:
		dst[0] = TypeDataUnreliable
		binary.BigEndian.PutUint32(dst[1:5], f.Ack)
		copy(dst[HeaderLenUnreliable:n], f.Payload)
		return n, nil

	case TypeAck:
		dst[0] = TypeAck
		binary.BigEndian.PutUint32(dst[1:5], f.Ack)
		return n, nil

	case TypeWelcome:
		dst[0] = TypeWelcome
		dst[1] = f.Flags
		binary.BigEndian.PutUint32(dst[2:6], f.Ack)
		return n, nil

	case TypeClose:
		dst[0] = TypeClose
		dst[1] = f.Reason
		if len(f.Payload) > 0 {
			copy(dst[HeaderLenClose:n], f.Payload)
		}
		return n, nil

	default:
		return 0, fmt.Errorf("%w: 0x%02x", ErrUnknownType, f.Type)
	}
}

// Encode serializes a Frame into a newly allocated big-endian binary WebSocket payload.
func Encode(f Frame) ([]byte, error) {
	n, err := encodedLength(f)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, n)
	_, err = EncodeTo(buf, f)
	if err != nil {
		return nil, err
	}
	return buf, nil
}

// Decode parses a big-endian binary WebSocket payload into a Frame.
// The returned Payload slice aliases raw and should be copied if retained.
func Decode(raw []byte) (Frame, error) {
	if len(raw) == 0 {
		return Frame{}, ErrFrameTooShort
	}
	if len(raw) > MaxWsFrameSize {
		return Frame{}, ErrFrameTooLarge
	}

	switch raw[0] {
	case TypeDataSequenced:
		if len(raw) < HeaderLenSequenced+1 {
			if len(raw) == HeaderLenSequenced {
				return Frame{}, ErrPayloadEmpty
			}
			return Frame{}, ErrFrameTooShort
		}
		payload := raw[HeaderLenSequenced:]
		if len(payload) > MaxUdpPayloadSize {
			return Frame{}, ErrPayloadTooLarge
		}
		seq := binary.BigEndian.Uint32(raw[1:5])
		if seq == 0 {
			return Frame{}, ErrInvalidSeq
		}
		return Frame{
			Type:    TypeDataSequenced,
			Seq:     seq,
			Ack:     binary.BigEndian.Uint32(raw[5:9]),
			Payload: payload,
		}, nil

	case TypeDataUnreliable:
		if len(raw) < HeaderLenUnreliable+1 {
			if len(raw) == HeaderLenUnreliable {
				return Frame{}, ErrPayloadEmpty
			}
			return Frame{}, ErrFrameTooShort
		}
		payload := raw[HeaderLenUnreliable:]
		if len(payload) > MaxUdpPayloadSize {
			return Frame{}, ErrPayloadTooLarge
		}
		return Frame{
			Type:    TypeDataUnreliable,
			Ack:     binary.BigEndian.Uint32(raw[1:5]),
			Payload: payload,
		}, nil

	case TypeAck:
		if len(raw) != LenAck {
			return Frame{}, fmt.Errorf("%w: ACK expected %d bytes, got %d", ErrFrameTooShort, LenAck, len(raw))
		}
		return Frame{
			Type: TypeAck,
			Ack:  binary.BigEndian.Uint32(raw[1:5]),
		}, nil

	case TypeWelcome:
		if len(raw) != LenWelcome {
			return Frame{}, fmt.Errorf("%w: WELCOME expected %d bytes, got %d", ErrFrameTooShort, LenWelcome, len(raw))
		}
		return Frame{
			Type:  TypeWelcome,
			Flags: raw[1],
			Ack:   binary.BigEndian.Uint32(raw[2:6]),
		}, nil

	case TypeClose:
		if len(raw) < HeaderLenClose {
			return Frame{}, ErrFrameTooShort
		}
		var payload []byte
		if len(raw) > HeaderLenClose {
			payload = raw[HeaderLenClose:]
		}
		return Frame{
			Type:    TypeClose,
			Reason:  raw[1],
			Payload: payload,
		}, nil

	default:
		return Frame{}, fmt.Errorf("%w: 0x%02x", ErrUnknownType, raw[0])
	}
}
