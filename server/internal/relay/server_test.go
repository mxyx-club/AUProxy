package relay

import (
	"bytes"
	"context"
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

func TestRelayFreshSessionIgnoresStaleLastAck(t *testing.T) {
	udpSrv, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid := "1234567890abcdef1234567890abcdef"
	sec := "fedcba0987654321fedcba0987654321"
	ws, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid+"&last_ack=100", http.Header{
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer ws.Close()

	w := readFrame(t, ws, 2*time.Second)
	if w.Type != protocol.TypeWelcome || (w.Flags&protocol.WelcomeFlagResumed) != 0 {
		t.Fatalf("expected fresh WELCOME, got %+v", w)
	}

	writeFrame(t, ws, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 1, Ack: 0, Payload: []byte{0x08, 0x01}})
	buf := make([]byte, 256)
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, clientAddr, err := udpSrv.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("udp read: %v", err)
	}

	_, _ = udpSrv.WriteToUDP([]byte{0x01, 0x01}, clientAddr)
	_, _ = udpSrv.WriteToUDP([]byte{0x01, 0x02}, clientAddr)

	f1 := readFrame(t, ws, 2*time.Second)
	f2 := readFrame(t, ws, 2*time.Second)
	if f1.Seq != 1 || f2.Seq != 2 {
		t.Fatalf("expected seq 1 and 2 on fresh session despite stale last_ack=100, got %d and %d", f1.Seq, f2.Seq)
	}
}

func TestRelayRejectsOversizedLastAckOnResume(t *testing.T) {
	udpSrv, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}
	cfg.ResumeGraceSeconds = 5

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid := "2234567890abcdef1234567890abcdef"
	sec := "eedcba0987654321fedcba0987654321"
	headers := http.Header{
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	}

	ws1, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid, headers)
	if err != nil {
		t.Fatalf("dial ws1: %v", err)
	}
	_ = readFrame(t, ws1, 2*time.Second)
	writeFrame(t, ws1, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 1, Ack: 0, Payload: []byte{0x08, 0x02}})
	buf := make([]byte, 256)
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, clientAddr, err := udpSrv.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("udp read: %v", err)
	}
	_, _ = udpSrv.WriteToUDP([]byte{0x01, 0xAA}, clientAddr)
	f1 := readFrame(t, ws1, 2*time.Second)
	if f1.Seq != 1 {
		t.Fatalf("expected seq=1, got %d", f1.Seq)
	}
	_ = ws1.UnderlyingConn().Close()
	time.Sleep(80 * time.Millisecond)

	// Reconnect with oversized last_ack=999 > lastAssigned(1) -> must reject with CLOSE(reason=3).
	ws2, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid+"&last_ack=999&resume=1", headers)
	if err != nil {
		t.Fatalf("dial ws2: %v", err)
	}
	defer ws2.Close()
	fr := readFrame(t, ws2, 2*time.Second)
	if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonSessionMismatch {
		t.Fatalf("expected CLOSE(reason=%d), got %+v", protocol.CloseReasonSessionMismatch, fr)
	}

	r, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	defer r.Body.Close()
	var h session.HealthSnapshot
	_ = json.NewDecoder(r.Body).Decode(&h)
	if h.ActiveSessions != 0 {
		t.Fatalf("expected active_sessions == 0 after mismatch close, got %d", h.ActiveSessions)
	}
}

func TestRelayRejectsResumeOnlyWhenSessionMissing(t *testing.T) {
	_, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	_, resp, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid=6234567890abcdef1234567890abcdef&last_ack=0&resume=1", http.Header{
		"X-Session-Secret":   {"aedcba0987654321fedcba0987654321"},
		"X-Protocol-Version": {"1"},
	})
	if err == nil || resp == nil || resp.StatusCode != http.StatusGone {
		t.Fatalf("expected 410 Gone for resume=1 on missing session, got err=%v resp=%v", err, resp)
	}

	r, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	defer r.Body.Close()
	var h session.HealthSnapshot
	_ = json.NewDecoder(r.Body).Decode(&h)
	if h.ActiveSessions != 0 || h.TotalCreated != 0 {
		t.Fatalf("expected zero sessions created for missing resume=1, got %+v", h)
	}
}

func TestRelayInitialWelcomeLostRetryWithStaleLastAckRejected(t *testing.T) {
	_, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}
	cfg.ResumeGraceSeconds = 5

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid := "7234567890abcdef1234567890abcdef"
	sec := "9edcba0987654321fedcba0987654321"
	headers := http.Header{
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	}

	// Simulate first connect creating S1 whose WELCOME is lost before client reads it.
	ws1, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid+"&last_ack=5", headers)
	if err != nil {
		t.Fatalf("dial ws1: %v", err)
	}
	_ = ws1.UnderlyingConn().Close()
	time.Sleep(60 * time.Millisecond)

	// Retry carrying stale last_ack=5 -> S1 has lastAssigned=0, must emit CLOSE(reason=3) NOT WELCOME(flags=1).
	ws2, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid+"&last_ack=5", headers)
	if err != nil {
		t.Fatalf("dial ws2: %v", err)
	}
	defer ws2.Close()

	fr := readFrame(t, ws2, 2*time.Second)
	if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonSessionMismatch {
		t.Fatalf("expected CLOSE(reason=%d) on stale retry after lost WELCOME, got %+v", protocol.CloseReasonSessionMismatch, fr)
	}

	r, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	defer r.Body.Close()
	var h session.HealthSnapshot
	_ = json.NewDecoder(r.Body).Decode(&h)
	if h.ActiveSessions != 0 {
		t.Fatalf("expected active_sessions == 0, got %d", h.ActiveSessions)
	}
}

func TestRelayRejectsC2SSequenceGap(t *testing.T) {
	udpSrv, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	ws, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid=8234567890abcdef1234567890abcdef", http.Header{
		"X-Session-Secret":   {"8edcba0987654321fedcba0987654321"},
		"X-Protocol-Version": {"1"},
	})
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer ws.Close()
	_ = readFrame(t, ws, 2*time.Second)

	writeFrame(t, ws, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 1, Ack: 0, Payload: []byte{0x08, 0x01}})
	buf := make([]byte, 256)
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err := udpSrv.ReadFromUDP(buf)
	if err != nil || !bytes.Equal(buf[:n], []byte{0x08, 0x01}) {
		t.Fatalf("expected seq=1 on UDP, got n=%d err=%v", n, err)
	}

	// Skip seq=2 and send seq=3 -> server must NOT deliver seq=3 and must emit CLOSE(reason=2).
	writeFrame(t, ws, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 3, Ack: 0, Payload: []byte{0x08, 0x03}})
	fr := readFrame(t, ws, 2*time.Second)
	if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonResumeIncomplete {
		t.Fatalf("expected CLOSE(reason=%d) on c2s gap, got %+v", protocol.CloseReasonResumeIncomplete, fr)
	}

	_ = udpSrv.SetReadDeadline(time.Now().Add(120 * time.Millisecond))
	if nExtra, _, err := udpSrv.ReadFromUDP(buf); err == nil && nExtra > 0 {
		t.Fatalf("UDP server must not receive post-gap frame seq=3, got %x", buf[:nExtra])
	}

	r, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	defer r.Body.Close()
	var h session.HealthSnapshot
	_ = json.NewDecoder(r.Body).Decode(&h)
	if h.ActiveSessions != 0 {
		t.Fatalf("expected active_sessions == 0 after c2s gap, got %d", h.ActiveSessions)
	}
}

func TestRelayStaleGenCannotAckOrInjectUDP(t *testing.T) {
	udpSrv, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}
	cfg.ResumeGraceSeconds = 5

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid := "9234567890abcdef1234567890abcdef"
	sec := "7edcba0987654321fedcba0987654321"
	headers := http.Header{
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	}

	ws1, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid, headers)
	if err != nil {
		t.Fatalf("dial ws1: %v", err)
	}
	defer ws1.Close()
	_ = readFrame(t, ws1, 2*time.Second)

	writeFrame(t, ws1, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 1, Ack: 0, Payload: []byte{0x08, 0x11}})
	buf := make([]byte, 256)
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, clientAddr, err := udpSrv.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("udp read: %v", err)
	}

	// Send s2c seq=1 on ws1 and DO NOT ack it.
	if _, err := udpSrv.WriteToUDP([]byte{0x01, 0x77}, clientAddr); err != nil {
		t.Fatalf("udp write: %v", err)
	}
	f1 := readFrame(t, ws1, 2*time.Second)
	if f1.Type != protocol.TypeDataSequenced || f1.Seq != 1 {
		t.Fatalf("expected s2c seq=1 on ws1, got %+v", f1)
	}

	// Replace ws1 directly with ws2 (last_ack=0 -> server must replay seq=1).
	ws2, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid+"&last_ack=0&resume=1", headers)
	if err != nil {
		t.Fatalf("dial ws2: %v", err)
	}
	defer ws2.Close()

	// Best-effort send stale ACK, unreliable 0x00, sequenced seq=2, and CLOSE from ws1.
	for _, stale := range []protocol.Frame{
		{Type: protocol.TypeAck, Ack: 1},
		{Type: protocol.TypeDataUnreliable, Ack: 1, Payload: []byte{0x00, 0xDE, 0xAD}},
		{Type: protocol.TypeDataSequenced, Seq: 2, Ack: 1, Payload: []byte{0x01, 0xDE, 0xAD}},
		{Type: protocol.TypeClose, Reason: 0},
	} {
		raw, _ := protocol.Encode(stale)
		_ = ws1.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
		_ = ws1.WriteMessage(websocket.BinaryMessage, raw)
	}

	w2 := readFrame(t, ws2, 2*time.Second)
	if w2.Type != protocol.TypeWelcome || (w2.Flags&protocol.WelcomeFlagResumed) == 0 {
		t.Fatalf("expected resumed welcome on ws2, got %+v", w2)
	}
	replayed := readFrame(t, ws2, 2*time.Second)
	if replayed.Type != protocol.TypeDataSequenced || replayed.Seq != 1 || !bytes.Equal(replayed.Payload, []byte{0x01, 0x77}) {
		t.Fatalf("expected ws2 to receive replayed seq=1, got %+v", replayed)
	}

	// UDP server must NOT have received ws1's stale 0x00 or seq=2; ws2's seq=2 must still work.
	writeFrame(t, ws2, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 2, Ack: 1, Payload: []byte{0x01, 0xCA, 0xFE}})
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err := udpSrv.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("expected ws2 seq=2 on UDP: %v", err)
	}
	if !bytes.Equal(buf[:n], []byte{0x01, 0xCA, 0xFE}) {
		t.Fatalf("expected ws2 payload [01 ca fe], got %x (stale ws1 injected traffic!)", buf[:n])
	}
}

func TestRelayExtractClientIPRightmostUntrustedXFF(t *testing.T) {
	cfg := config.Default()
	cfg.TrustProxyHeaders = true
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(cfg, log.New(io.Discard, "", 0))

	req := httptest.NewRequest(http.MethodGet, "/ws-tunnel", nil)
	req.RemoteAddr = "127.0.0.1:44444"
	req.Header.Set("X-Forwarded-For", "1.2.3.4, 198.51.100.7")
	if got := srv.extractClientIP(req); got != "198.51.100.7" {
		t.Fatalf("expected rightmost untrusted IP 198.51.100.7, got %q", got)
	}

	// Multi-hop trusted proxies: skip 10.0.0.5 and pick 198.51.100.7 (not spoofed 1.2.3.4).
	cfgMulti := config.Default()
	cfgMulti.TrustProxyHeaders = true
	cfgMulti.TrustedProxyCIDRs = []string{"127.0.0.0/8", "10.0.0.0/24"}
	if err := cfgMulti.Validate(); err != nil {
		t.Fatal(err)
	}
	srvMulti := NewServer(cfgMulti, log.New(io.Discard, "", 0))
	reqMulti := httptest.NewRequest(http.MethodGet, "/ws-tunnel", nil)
	reqMulti.RemoteAddr = "127.0.0.1:44444"
	reqMulti.Header.Add("X-Forwarded-For", "1.2.3.4, 198.51.100.7")
	reqMulti.Header.Add("X-Forwarded-For", "10.0.0.5")
	if got := srvMulti.extractClientIP(reqMulti); got != "198.51.100.7" {
		t.Fatalf("expected 198.51.100.7 across multi-hop XFF, got %q", got)
	}

	// Malformed trailing hop falls back to remoteHost instead of trusting spoofed left prefix.
	reqBad := httptest.NewRequest(http.MethodGet, "/ws-tunnel", nil)
	reqBad.RemoteAddr = "127.0.0.1:44444"
	reqBad.Header.Set("X-Forwarded-For", "198.51.100.7, not-an-ip")
	if got := srvMulti.extractClientIP(reqBad); got != "127.0.0.1" {
		t.Fatalf("expected fallback to 127.0.0.1 on malformed XFF, got %q", got)
	}

	// Multi-hop with X-Real-IP set to outer trusted LB IP (or spoofed): XFF must win!
	reqMultiReal := httptest.NewRequest(http.MethodGet, "/ws-tunnel", nil)
	reqMultiReal.RemoteAddr = "127.0.0.1:44444"
	reqMultiReal.Header.Set("X-Real-IP", "10.0.0.5")
	reqMultiReal.Header.Set("X-Forwarded-For", "1.2.3.4, 198.51.100.7, 10.0.0.5")
	if got := srvMulti.extractClientIP(reqMultiReal); got != "198.51.100.7" {
		t.Fatalf("expected XFF 198.51.100.7 to override outer proxy X-Real-IP, got %q", got)
	}

	reqSpoofedReal := httptest.NewRequest(http.MethodGet, "/ws-tunnel", nil)
	reqSpoofedReal.RemoteAddr = "127.0.0.1:44444"
	reqSpoofedReal.Header.Set("X-Real-IP", "9.9.9.9")
	reqSpoofedReal.Header.Set("X-Forwarded-For", "198.51.100.7, 10.0.0.5")
	if got := srvMulti.extractClientIP(reqSpoofedReal); got != "198.51.100.7" {
		t.Fatalf("expected XFF 198.51.100.7 to override spoofed X-Real-IP, got %q", got)
	}

	// Single-hop with untrusted X-Real-IP and no XFF falls back to X-Real-IP.
	reqOnlyReal := httptest.NewRequest(http.MethodGet, "/ws-tunnel", nil)
	reqOnlyReal.RemoteAddr = "127.0.0.1:44444"
	reqOnlyReal.Header.Set("X-Real-IP", "198.51.100.7")
	if got := srvMulti.extractClientIP(reqOnlyReal); got != "198.51.100.7" {
		t.Fatalf("expected X-Real-IP fallback 198.51.100.7, got %q", got)
	}

	// Single-hop with trusted proxy IP in X-Real-IP and no XFF falls back to remoteHost.
	reqTrustedReal := httptest.NewRequest(http.MethodGet, "/ws-tunnel", nil)
	reqTrustedReal.RemoteAddr = "127.0.0.1:44444"
	reqTrustedReal.Header.Set("X-Real-IP", "10.0.0.5")
	if got := srvMulti.extractClientIP(reqTrustedReal); got != "127.0.0.1" {
		t.Fatalf("expected remoteHost fallback 127.0.0.1 when X-Real-IP is a trusted proxy, got %q", got)
	}

	// Untrusted peer must ignore forwarding headers completely.
	reqUntrusted := httptest.NewRequest(http.MethodGet, "/ws-tunnel", nil)
	reqUntrusted.RemoteAddr = "203.0.113.99:55555"
	reqUntrusted.Header.Set("X-Real-IP", "1.1.1.1")
	reqUntrusted.Header.Set("X-Forwarded-For", "2.2.2.2")
	if got := srvMulti.extractClientIP(reqUntrusted); got != "203.0.113.99" {
		t.Fatalf("expected untrusted peer IP 203.0.113.99, got %q", got)
	}
}

func TestRelayCrossIPStaleResumeDoesNotStealIPQuotaOrKillActiveSession(t *testing.T) {
	udpSrv, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}
	cfg.MaxSessionsPerIP = 1
	cfg.TrustProxyHeaders = true
	cfg.TrustedProxyCIDRs = []string{"127.0.0.0/8"}
	cfg.ResumeGraceSeconds = 5

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid1 := "a234567890abcdef1234567890abcdef"
	sec1 := "6edcba0987654321fedcba0987654321"
	headersB := http.Header{
		"X-Session-Secret":   {sec1},
		"X-Protocol-Version": {"1"},
		"X-Forwarded-For":    {"198.51.100.2"},
	}

	wsB, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid1, headersB)
	if err != nil {
		t.Fatalf("dial wsB: %v", err)
	}
	defer wsB.Close()
	_ = readFrame(t, wsB, 2*time.Second)

	writeFrame(t, wsB, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 1, Ack: 0, Payload: []byte{0x08, 0x01}})
	buf := make([]byte, 256)
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, clientAddr, err := udpSrv.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("udp read seq=1: %v", err)
	}
	if _, err := udpSrv.WriteToUDP([]byte{0x01, 0x55}, clientAddr); err != nil {
		t.Fatalf("udp write s2c seq=1: %v", err)
	}
	s1 := readFrame(t, wsB, 2*time.Second)
	if s1.Seq != 1 {
		t.Fatalf("expected s2c seq=1, got %+v", s1)
	}

	// Ack seq=1 and follow with c2s seq=2 so we know wsReaderLoop has committed maxAckedSeq=1.
	writeFrame(t, wsB, protocol.Frame{Type: protocol.TypeAck, Ack: 1})
	writeFrame(t, wsB, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 2, Ack: 1, Payload: []byte{0x01, 0x02}})
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	if n, _, err := udpSrv.ReadFromUDP(buf); err != nil || !bytes.Equal(buf[:n], []byte{0x01, 0x02}) {
		t.Fatalf("expected c2s seq=2 on UDP, got n=%d err=%v", n, err)
	}

	// Stale cross-IP resume from IP A with last_ack=0 < maxAckedSeq(1) must be rejected with CLOSE(3)
	// WITHOUT migrating IP quota from B to A or closing wsB.
	wsStaleA, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid1+"&last_ack=0&resume=1", http.Header{
		"X-Session-Secret":   {sec1},
		"X-Protocol-Version": {"1"},
		"X-Forwarded-For":    {"198.51.100.1"},
	})
	if err != nil {
		t.Fatalf("dial stale A: %v", err)
	}
	defer wsStaleA.Close()
	fr := readFrame(t, wsStaleA, 2*time.Second)
	if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonSessionMismatch {
		t.Fatalf("expected CLOSE(reason=%d) for stale cross-IP resume, got %+v", protocol.CloseReasonSessionMismatch, fr)
	}

	// Verify active_sessions == 1 and total_resumed == 0.
	r, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	var h session.HealthSnapshot
	_ = json.NewDecoder(r.Body).Decode(&h)
	_ = r.Body.Close()
	if h.ActiveSessions != 1 || h.TotalResumed != 0 {
		t.Fatalf("expected active_sessions=1 total_resumed=0 after rejected stale resume, got %+v", h)
	}

	// IP B still owns sid1's quota -> opening sid3 from IP B must fail with 429.
	_, respB, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid=b234567890abcdef1234567890abcdef", http.Header{
		"X-Session-Secret":   {"5edcba0987654321fedcba0987654321"},
		"X-Protocol-Version": {"1"},
		"X-Forwarded-For":    {"198.51.100.2"},
	})
	if err == nil || respB == nil || respB.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 for IP B (still credited with sid1), got err=%v resp=%v", err, respB)
	}

	// IP A's quota was NOT consumed -> opening distinct sid2 from IP A must succeed.
	wsA2, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid=c234567890abcdef1234567890abcdef", http.Header{
		"X-Session-Secret":   {"4edcba0987654321fedcba0987654321"},
		"X-Protocol-Version": {"1"},
		"X-Forwarded-For":    {"198.51.100.1"},
	})
	if err != nil {
		t.Fatalf("expected IP A to retain its quota and open sid2, got %v", err)
	}
	defer wsA2.Close()
	_ = readFrame(t, wsA2, 2*time.Second)

	// Active wsB continues forwarding cleanly.
	writeFrame(t, wsB, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 3, Ack: 1, Payload: []byte{0x01, 0x03}})
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	if n, _, err := udpSrv.ReadFromUDP(buf); err != nil || !bytes.Equal(buf[:n], []byte{0x01, 0x03}) {
		t.Fatalf("expected active wsB seq=3 on UDP, got n=%d err=%v", n, err)
	}
}

func TestRelayStaleReaderCloseDoesNotKillReplacementWS(t *testing.T) {
	udpSrv, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}
	cfg.ResumeGraceSeconds = 5

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid := "3234567890abcdef1234567890abcdef"
	sec := "dedcba0987654321fedcba0987654321"
	headers := http.Header{
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	}

	ws1, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid, headers)
	if err != nil {
		t.Fatalf("dial ws1: %v", err)
	}
	defer ws1.Close()
	_ = readFrame(t, ws1, 2*time.Second)

	// Replace ws1 directly with ws2 (last_ack=0 -> resumed welcome).
	ws2, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid+"&last_ack=0&resume=1", headers)
	if err != nil {
		t.Fatalf("dial ws2: %v", err)
	}
	defer ws2.Close()
	w2 := readFrame(t, ws2, 2*time.Second)
	if (w2.Flags & protocol.WelcomeFlagResumed) == 0 {
		t.Fatalf("expected ws2 resumed welcome, got %+v", w2)
	}

	// Best-effort send CLOSE from stale ws1; ws2 must remain alive and forward traffic!
	rawClose, _ := protocol.Encode(protocol.Frame{Type: protocol.TypeClose, Reason: 0})
	_ = ws1.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
	_ = ws1.WriteMessage(websocket.BinaryMessage, rawClose)
	time.Sleep(80 * time.Millisecond)

	writeFrame(t, ws2, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 1, Ack: 0, Payload: []byte{0x08, 0x99}})
	buf := make([]byte, 256)
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err := udpSrv.ReadFromUDP(buf)
	if err != nil || !bytes.Equal(buf[:n], []byte{0x08, 0x99}) {
		t.Fatalf("expected ws2 to stay alive and deliver packet, got n=%d err=%v", n, err)
	}
}

func TestRelayRejectsIncompleteResumeOnReplayOverflow(t *testing.T) {
	udpSrv, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}
	cfg.ReplayMaxFrames = 2
	cfg.ResumeGraceSeconds = 5

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid := "4234567890abcdef1234567890abcdef"
	sec := "cedcba0987654321fedcba0987654321"
	headers := http.Header{
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	}

	ws1, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid, headers)
	if err != nil {
		t.Fatalf("dial ws1: %v", err)
	}
	_ = readFrame(t, ws1, 2*time.Second)
	writeFrame(t, ws1, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 1, Ack: 0, Payload: []byte{0x08, 0x05}})
	buf := make([]byte, 256)
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, clientAddr, err := udpSrv.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("udp read: %v", err)
	}
	_ = ws1.UnderlyingConn().Close()
	time.Sleep(80 * time.Millisecond)

	// Send 3 sequenced frames while detached so seq=1 is evicted (maxFrames=2).
	for i := byte(1); i <= 3; i++ {
		_, _ = udpSrv.WriteToUDP([]byte{0x01, i}, clientAddr)
	}
	time.Sleep(100 * time.Millisecond)

	ws2, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid+"&last_ack=0", headers)
	if err != nil {
		t.Fatalf("dial ws2: %v", err)
	}
	defer ws2.Close()

	fr := readFrame(t, ws2, 2*time.Second)
	if fr.Type != protocol.TypeClose || fr.Reason != session.CloseReasonResumeIncomplete {
		t.Fatalf("expected CLOSE(reason=%d), got %+v", session.CloseReasonResumeIncomplete, fr)
	}

	r, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	defer r.Body.Close()
	var h session.HealthSnapshot
	_ = json.NewDecoder(r.Body).Decode(&h)
	if h.ReplayEvicted == 0 {
		t.Fatalf("expected replay_evicted > 0 in /healthz, got %+v", h)
	}
	if h.ActiveSessions != 0 {
		t.Fatalf("expected active_sessions == 0 after incomplete resume close, got %d", h.ActiveSessions)
	}
}

func TestRelayRejectsNewConnectionsWhenDraining(t *testing.T) {
	_, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	srv.CloseAll()

	_, resp, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid=5234567890abcdef1234567890abcdef", http.Header{
		"X-Session-Secret":   {"bedcba0987654321fedcba0987654321"},
		"X-Protocol-Version": {"1"},
	})
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable when draining, got err=%v resp=%v", err, resp)
	}
}

func TestRelayCloseAllSendsServerShutdownCloseFrame(t *testing.T) {
	_, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	ws, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid=d234567890abcdef1234567890abcdef", http.Header{
		"X-Session-Secret":   {"3edcba0987654321fedcba0987654321"},
		"X-Protocol-Version": {"1"},
	})
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer ws.Close()
	_ = readFrame(t, ws, 2*time.Second)

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.CloseAll()
	}()

	fr := readFrame(t, ws, 2*time.Second)
	if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonServerShutdown {
		t.Fatalf("expected CLOSE(reason=%d) on CloseAll, got %+v", protocol.CloseReasonServerShutdown, fr)
	}
	<-done
}

func TestRelayDrainingAllowsExistingResumeRejectsNewAndReportsHealth(t *testing.T) {
	udpSrv, udpAddr := startFakeUDPServer(t)
	cfg := config.Default()
	cfg.Nodes = map[string]string{"default": udpAddr}
	cfg.ResumeGraceSeconds = 5

	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	defer srv.CloseAll()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	sid := "e234567890abcdef1234567890abcdef"
	sec := "2edcba0987654321fedcba0987654321"
	headers := http.Header{
		"X-Session-Secret":   {sec},
		"X-Protocol-Version": {"1"},
	}

	ws1, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid, headers)
	if err != nil {
		t.Fatalf("dial ws1: %v", err)
	}
	_ = readFrame(t, ws1, 2*time.Second)
	writeFrame(t, ws1, protocol.Frame{Type: protocol.TypeDataSequenced, Seq: 1, Ack: 0, Payload: []byte{0x08, 0x01}})
	buf := make([]byte, 256)
	_ = udpSrv.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := udpSrv.ReadFromUDP(buf); err != nil {
		t.Fatalf("udp read: %v", err)
	}

	srv.StartDraining()

	// /healthz reports status="draining" and draining=true with HTTP 200.
	r, err := http.Get(ts.URL + "/healthz")
	if err != nil || r.StatusCode != http.StatusOK {
		t.Fatalf("healthz failed: err=%v resp=%v", err, r)
	}
	var h session.HealthSnapshot
	_ = json.NewDecoder(r.Body).Decode(&h)
	_ = r.Body.Close()
	if h.Status != "draining" || !h.Draining || h.ActiveSessions != 1 {
		t.Fatalf("unexpected draining healthz: %+v", h)
	}

	// New session is rejected with 503.
	_, respNew, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid=f234567890abcdef1234567890abcdef", headers)
	if err == nil || respNew == nil || respNew.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for new session during drain, got err=%v resp=%v", err, respNew)
	}

	// Existing session can still reconnect seamlessly during drain.
	_ = ws1.UnderlyingConn().Close()
	time.Sleep(60 * time.Millisecond)

	ws2, _, err := dialWS(t, ts.URL, "/ws-tunnel?node=default&sid="+sid+"&last_ack=0&resume=1", headers)
	if err != nil {
		t.Fatalf("expected existing session resume to succeed during drain, got %v", err)
	}
	defer ws2.Close()
	w2 := readFrame(t, ws2, 2*time.Second)
	if w2.Type != protocol.TypeWelcome || (w2.Flags&protocol.WelcomeFlagResumed) == 0 {
		t.Fatalf("expected resumed WELCOME during drain, got %+v", w2)
	}

	drainedCh := make(chan bool, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go func() {
		drainedCh <- srv.WaitDrained(ctx)
	}()

	writeFrame(t, ws2, protocol.Frame{Type: protocol.TypeClose, Reason: 0})
	if !<-drainedCh {
		t.Fatal("expected WaitDrained to complete immediately after client CLOSE")
	}
}
