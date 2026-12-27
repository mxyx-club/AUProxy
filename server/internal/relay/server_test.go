package relay

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/auproxy/server/internal/config"
	"github.com/auproxy/server/internal/protocol"
	"github.com/auproxy/server/internal/session"
	"github.com/gorilla/websocket"
)

func startFakeUDPServer(t *testing.T) (*net.UDPConn, string) {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, conn.LocalAddr().String()
}

func dialWS(t *testing.T, baseURL, pathAndQuery string, headers http.Header) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(baseURL, "http") + pathAndQuery
	dialer := websocket.Dialer{EnableCompression: false}
	return dialer.Dial(wsURL, headers)
}

func readFrame(t *testing.T, ws *websocket.Conn, timeout time.Duration) protocol.Frame {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(timeout))
	msgType, raw, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("read ws frame: %v", err)
	}
	if msgType != websocket.BinaryMessage {
		t.Fatalf("expected binary message, got %d", msgType)
	}
	f, err := protocol.Decode(raw)
	if err != nil {
		t.Fatalf("decode frame: %v", err)
	}
	return f
}

func writeFrame(t *testing.T, ws *websocket.Conn, f protocol.Frame) {
	t.Helper()
	raw, err := protocol.Encode(f)
	if err != nil {
		t.Fatalf("encode frame: %v", err)
	}
	_ = ws.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if err := ws.WriteMessage(websocket.BinaryMessage, raw); err != nil {
		t.Fatalf("write ws frame: %v", err)
	}
}

func TestRelayAuthAndValidation(t *testing.T) {
	_, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.RelayToken = "secret-token"
	cfg.Nodes = map[string]string{"default": udpAddr}
	cfg.MaxSessionsPerIP = 1

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid := "0123456789abcdef0123456789abcdef"
	sec := "abcdef0123456789abcdef0123456789"

	// 1. Missing token -> 401
	_, resp, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid, http.Header{
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	})
	if err == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got err=%v resp=%v", err, resp)
	}

	// 2. Unknown node -> 400
	_, resp, err = dialWS(t, ts.URL, "/ws-tunnel?node=evil&sid="+sid, http.Header{
		"X-Relay-Token":      {"secret-token"},
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	})
	if err == nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown node, got err=%v resp=%v", err, resp)
	}

	// 3. Valid connection succeeds
	ws1, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid, http.Header{
		"X-Relay-Token":      {"secret-token"},
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	})
	if err != nil {
		t.Fatalf("expected valid ws connection, got %v", err)
	}
	defer ws1.Close()
	welcome := readFrame(t, ws1, 2*time.Second)
	if welcome.Type != protocol.TypeWelcome || welcome.Flags != 0 || welcome.Ack != 0 {
		t.Fatalf("unexpected welcome: %+v", welcome)
	}

	// 4. Wrong secret resuming same sid -> 403
	_, resp, err = dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid, http.Header{
		"X-Relay-Token":      {"secret-token"},
		"X-Session-Secret":   {"11111111111111111111111111111111"},
		"X-Protocol-Version": {"1"},
	})
	if err == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for bad secret, got err=%v resp=%v", err, resp)
	}

	// 5. Second distinct session from same IP -> 429
	_, resp, err = dialWS(t, ts.URL, "/ws-tunnel?node=default&sid=99999999999999998888888888888888", http.Header{
		"X-Relay-Token":      {"secret-token"},
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	})
	if err == nil || resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 for per-IP limit, got err=%v resp=%v", err, resp)
	}

	// 6. Graceful CLOSE immediately releases session
	writeFrame(t, ws1, protocol.Frame{Type: protocol.TypeClose, Reason: 0})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r, err := http.Get(ts.URL + "/healthz")
		if err != nil {
			t.Fatalf("healthz failed: %v", err)
		}
		var h session.HealthSnapshot
		_ = json.NewDecoder(r.Body).Decode(&h)
		_ = r.Body.Close()
		if h.ActiveSessions == 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("expected active_sessions to reach 0 after CLOSE")
}

func TestRelayRoundTripResumeAndUnreliableDrop(t *testing.T) {
	udpDefault, addrDefault := startFakeUDPServer(t)
	udpHK, addrHK := startFakeUDPServer(t)

	cfg := config.Default()
	cfg.Nodes = map[string]string{
		"default": addrDefault,
		"hk":      addrHK,
	}
	cfg.ResumeGraceSeconds = 5
	cfg.IdleKeepaliveSeconds = 1
	cfg.ReadTimeoutSeconds = 5

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid := "aaaaaaaaaaaaaaaa1111111111111111"
	sec := "bbbbbbbbbbbbbbbb2222222222222222"
	headers := http.Header{
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	}

	ws, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=hk&sid="+sid, headers)
	if err != nil {
		t.Fatalf("dial hk: %v", err)
	}
	welcome := readFrame(t, ws, 2*time.Second)
	if welcome.Type != protocol.TypeWelcome || (welcome.Flags&protocol.WelcomeFlagResumed) != 0 {
		t.Fatalf("unexpected welcome: %+v", welcome)
	}

	// Send Hazel Hello (0x08) -> must hit HK fake UDP server, NOT default
	hello := []byte{0x08, 0x00, 0x01, 0x02}
	writeFrame(t, ws, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 1, Ack: 0, Payload: hello})

	buf := make([]byte, 2048)
	_ = udpHK.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, clientUDPAddr, err := udpHK.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("expected packet on hk UDP server: %v", err)
	}
	if !bytes.Equal(buf[:n], hello) {
		t.Fatalf("unexpected payload on hk: %v", buf[:n])
	}
	_ = udpDefault.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if nDef, _, err := udpDefault.ReadFromUDP(buf); err == nil && nDef > 0 {
		t.Fatal("default UDP server unexpectedly received hk packet")
	}

	// Server replies with 1 reliable packet
	s1 := []byte{0x01, 0x00, 0x10}
	if _, err := udpHK.WriteToUDP(s1, clientUDPAddr); err != nil {
		t.Fatalf("udp write s1: %v", err)
	}
	f1 := readFrame(t, ws, 2*time.Second)
	if f1.Type != protocol.TypeDataSequenced || f1.Seq != 1 || !bytes.Equal(f1.Payload, s1) {
		t.Fatalf("unexpected f1: %+v", f1)
	}

	// Simulate abrupt TCP/WS drop WITHOUT sending TypeClose!
	_ = ws.UnderlyingConn().Close()
	time.Sleep(100 * time.Millisecond)

	// While detached, Impostor sends 3 unreliable (0x00) and 3 reliable (0x01) packets.
	for i := 0; i < 3; i++ {
		_, _ = udpHK.WriteToUDP([]byte{0x00, byte(i + 1)}, clientUDPAddr)
	}
	for i := 0; i < 3; i++ {
		_, _ = udpHK.WriteToUDP([]byte{0x01, 0xAA, byte(i + 1)}, clientUDPAddr)
	}
	time.Sleep(100 * time.Millisecond)

	// Client reconnects with last_ack=1 (already received seq=1).
	ws2, _, err := dialWS(t, ts.URL, fmt.Sprintf("/ws-tunnel?node=hk&sid=%s&last_ack=1", sid), headers)
	if err != nil {
		t.Fatalf("resume dial: %v", err)
	}
	defer ws2.Close()

	w2 := readFrame(t, ws2, 2*time.Second)
	if w2.Type != protocol.TypeWelcome || (w2.Flags&protocol.WelcomeFlagResumed) == 0 || w2.Ack != 1 {
		t.Fatalf("expected resumed WELCOME with peer_last_seq=1, got %+v", w2)
	}

	// Must receive ONLY the 3 reliable packets in order (seq 2, 3, 4), zero stale 0x00!
	for i := 0; i < 3; i++ {
		fr := readFrame(t, ws2, 2*time.Second)
		expectedSeq := uint32(i + 2)
		expectedPayload := []byte{0x01, 0xAA, byte(i + 1)}
		if fr.Type != protocol.TypeDataSequenced || fr.Seq != expectedSeq || !bytes.Equal(fr.Payload, expectedPayload) {
			t.Fatalf("replay[%d] mismatch: got %+v want seq=%d payload=%v", i, fr, expectedSeq, expectedPayload)
		}
	}

	// Re-sending duplicate seq=1 must be ignored; seq=2 must hit fake Impostor from SAME UDP source port!
	writeFrame(t, ws2, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 1, Ack: 4, Payload: []byte{0x01, 0xDE, 0xAD}})
	writeFrame(t, ws2, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 2, Ack: 4, Payload: []byte{0x01, 0xBE, 0xEF}})

	_ = udpHK.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, afterAddr, err := udpHK.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("expected seq=2 packet after resume: %v", err)
	}
	if !bytes.Equal(buf[:n], []byte{0x01, 0xBE, 0xEF}) {
		t.Fatalf("expected deduplicated seq=2 payload, got %v", buf[:n])
	}
	if afterAddr.Port != clientUDPAddr.Port {
		t.Fatalf("UDP source port changed across WS resume: before=%d after=%d", clientUDPAddr.Port, afterAddr.Port)
	}
}

func TestRelayGraceExpiry(t *testing.T) {
	_, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}
	cfg.ResumeGraceSeconds = 1

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid := "cccccccccccccccc3333333333333333"
	sec := "dddddddddddddddd4444444444444444"
	ws, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid, http.Header{
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = readFrame(t, ws, 2*time.Second)
	_ = ws.UnderlyingConn().Close()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r, err := http.Get(ts.URL + "/healthz")
		if err != nil {
			t.Fatalf("healthz: %v", err)
		}
		var h session.HealthSnapshot
		_ = json.NewDecoder(r.Body).Decode(&h)
		_ = r.Body.Close()
		if h.ActiveSessions == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("expected session to expire after grace window")
}
