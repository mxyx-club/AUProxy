package protocol

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestRoundTripAllFrameTypes(t *testing.T) {
	tests := []struct {
		name  string
		frame Frame
	}{
		{
			name:  "sequenced reliable",
			frame: Frame{Type: TypeDataSequenced, Seq: 42, Ack: 19, Payload: []byte{0x01, 0x00, 0x05, 0xAA}},
		},
		{
			name:  "unreliable movement",
			frame: Frame{Type: TypeDataUnreliable, Ack: 7, Payload: []byte{0x00, 0x01, 0x02, 0x03}},
		},
		{
			name:  "ack",
			frame: Frame{Type: TypeAck, Ack: 123456},
		},
		{
			name:  "welcome resumed",
			frame: Frame{Type: TypeWelcome, Flags: WelcomeFlagResumed, Ack: 99},
		},
		{
			name:  "close with reason text",
			frame: Frame{Type: TypeClose, Reason: 1, Payload: []byte("client exit")},
		},
		{
			name:  "close without payload",
			frame: Frame{Type: TypeClose, Reason: 0},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := Encode(tc.frame)
			if err != nil {
				t.Fatalf("Encode failed: %v", err)
			}
			decoded, err := Decode(encoded)
			if err != nil {
				t.Fatalf("Decode failed: %v", err)
			}
			if decoded.Type != tc.frame.Type ||
				decoded.Seq != tc.frame.Seq ||
				decoded.Ack != tc.frame.Ack ||
				decoded.Flags != tc.frame.Flags ||
				decoded.Reason != tc.frame.Reason ||
				!bytes.Equal(decoded.Payload, tc.frame.Payload) {
				t.Fatalf("mismatch:\ngot:  %+v\nwant: %+v", decoded, tc.frame)
			}
		})
	}
}

func TestIsHazelUnreliable(t *testing.T) {
	if !IsHazelUnreliable([]byte{0x00, 0x01}) {
		t.Fatal("expected 0x00 to be unreliable")
	}
	for _, b := range []byte{0x01, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x16, 0x17} {
		if IsHazelUnreliable([]byte{b, 0x01}) {
			t.Fatalf("expected 0x%02x to be sequenced", b)
		}
	}
	if IsHazelUnreliable(nil) {
		t.Fatal("expected empty payload to be false")
	}
}

func TestDecodeValidation(t *testing.T) {
	if _, err := Decode(nil); !errors.Is(err, ErrFrameTooShort) {
		t.Fatalf("expected ErrFrameTooShort, got %v", err)
	}
	if _, err := Decode(make([]byte, MaxWsFrameSize+1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}
	// Sequenced with seq == 0
	badSeq := []byte{TypeDataSequenced, 0, 0, 0, 0, 0, 0, 0, 0, 0x01}
	if _, err := Decode(badSeq); !errors.Is(err, ErrInvalidSeq) {
		t.Fatalf("expected ErrInvalidSeq, got %v", err)
	}
	// Sequenced with empty payload
	emptySeq := []byte{TypeDataSequenced, 0, 0, 0, 1, 0, 0, 0, 0}
	if _, err := Decode(emptySeq); !errors.Is(err, ErrPayloadEmpty) {
		t.Fatalf("expected ErrPayloadEmpty, got %v", err)
	}
	// Unreliable with empty payload
	emptyUnrel := []byte{TypeDataUnreliable, 0, 0, 0, 0}
	if _, err := Decode(emptyUnrel); !errors.Is(err, ErrPayloadEmpty) {
		t.Fatalf("expected ErrPayloadEmpty, got %v", err)
	}
	// Wrong ACK length
	if _, err := Decode([]byte{TypeAck, 0, 0}); !errors.Is(err, ErrFrameTooShort) {
		t.Fatalf("expected ErrFrameTooShort for ACK, got %v", err)
	}
	// Unknown type
	if _, err := Decode([]byte{0xFF}); !errors.Is(err, ErrUnknownType) {
		t.Fatalf("expected ErrUnknownType, got %v", err)
	}
	// Oversized payload on encode
	if _, err := Encode(Frame{Type: TypeDataSequenced, Seq: 1, Payload: make([]byte, MaxUdpPayloadSize+1)}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge, got %v", err)
	}
}

func TestEncodeToMatchesEncodeAndRejectsShortBuffer(t *testing.T) {
	cases := []Frame{
		{Type: TypeDataSequenced, Seq: 7, Ack: 3, Payload: []byte{0x01, 0xAA, 0xBB}},
		{Type: TypeDataUnreliable, Ack: 11, Payload: []byte{0x00, 0x10, 0x20, 0x30}},
		{Type: TypeAck, Ack: 999},
		{Type: TypeWelcome, Flags: WelcomeFlagResumed, Ack: 55},
		{Type: TypeClose, Reason: 3, Payload: []byte("bye")},
		{Type: TypeClose, Reason: 0},
	}

	var dst [MaxWsFrameSize]byte
	for _, f := range cases {
		want, err := Encode(f)
		if err != nil {
			t.Fatalf("Encode failed: %v", err)
		}
		n, err := EncodeTo(dst[:], f)
		if err != nil {
			t.Fatalf("EncodeTo failed: %v", err)
		}
		if n != len(want) || !bytes.Equal(dst[:n], want) {
			t.Fatalf("EncodeTo mismatch: got %x want %x", dst[:n], want)
		}
		if _, err := EncodeTo(dst[:n-1], f); !errors.Is(err, io.ErrShortBuffer) {
			t.Fatalf("expected io.ErrShortBuffer, got %v", err)
		}
	}
}

func BenchmarkEncodeToDecode(b *testing.B) {
	payload := make([]byte, 128)
	payload[0] = 0x01
	f := Frame{Type: TypeDataSequenced, Seq: 42, Ack: 19, Payload: payload}
	var buf [MaxWsFrameSize]byte

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n, err := EncodeTo(buf[:], f)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := Decode(buf[:n]); err != nil {
			b.Fatal(err)
		}
	}
}
