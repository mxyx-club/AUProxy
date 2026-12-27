package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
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

// Encode serializes a Frame into a big-endian binary WebSocket payload.
func Encode(f Frame) ([]byte, error) {
	switch f.Type {
	case TypeDataSequenced:
		if f.Seq == 0 {
			return nil, ErrInvalidSeq
		}
		if len(f.Payload) == 0 {
			return nil, ErrPayloadEmpty
		}
		if len(f.Payload) > MaxUdpPayloadSize {
			return nil, ErrPayloadTooLarge
		}
		buf := make([]byte, HeaderLenSequenced+len(f.Payload))
		buf[0] = TypeDataSequenced
		binary.BigEndian.PutUint32(buf[1:5], f.Seq)
		binary.BigEndian.PutUint32(buf[5:9], f.Ack)
		copy(buf[9:], f.Payload)
		return buf, nil

	case TypeDataUnreliable:
		if len(f.Payload) == 0 {
			return nil, ErrPayloadEmpty
		}
		if len(f.Payload) > MaxUdpPayloadSize {
			return nil, ErrPayloadTooLarge
		}
		buf := make([]byte, HeaderLenUnreliable+len(f.Payload))
		buf[0] = TypeDataUnreliable
		binary.BigEndian.PutUint32(buf[1:5], f.Ack)
		copy(buf[5:], f.Payload)
		return buf, nil

	case TypeAck:
		buf := make([]byte, LenAck)
		buf[0] = TypeAck
		binary.BigEndian.PutUint32(buf[1:5], f.Ack)
		return buf, nil

	case TypeWelcome:
		buf := make([]byte, LenWelcome)
		buf[0] = TypeWelcome
		buf[1] = f.Flags
		binary.BigEndian.PutUint32(buf[2:6], f.Ack)
		return buf, nil

	case TypeClose:
		if HeaderLenClose+len(f.Payload) > MaxWsFrameSize {
			return nil, ErrFrameTooLarge
		}
		buf := make([]byte, HeaderLenClose+len(f.Payload))
		buf[0] = TypeClose
		buf[1] = f.Reason
		copy(buf[2:], f.Payload)
		return buf, nil

	default:
		return nil, fmt.Errorf("%w: 0x%02x", ErrUnknownType, f.Type)
	}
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
