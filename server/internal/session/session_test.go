package session

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/auproxy/server/internal/config"
	"github.com/auproxy/server/internal/protocol"
	"github.com/gorilla/websocket"
)

func newTestWSPair(t *testing.T) (serverWS *websocket.Conn, clientWS *websocket.Conn) {
	t.Helper()
	srvCh := make(chan *websocket.Conn, 1)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade failed: %v", err)
			return
		}
		srvCh <- ws
	}))
	t.Cleanup(ts.Close)

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	cli, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial ws pair: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	srv := <-srvCh
	t.Cleanup(func() { _ = srv.Close() })
	return srv, cli
}

func newTestSession(t *testing.T, maxFrames int, onClosed func(*Session)) *Session {
	t.Helper()
	udpSrv, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	t.Cleanup(func() { _ = udpSrv.Close() })

	cfg := config.Default()
	cfg.ReplayMaxFrames = maxFrames
	cfg.IdleKeepaliveSeconds = 1
	cfg.ReadTimeoutSeconds = 5
	cfg.WriteTimeoutSeconds = 5

	s, err := NewSessionWithAddr(
		"aaaaaaaaaaaaaaaa1111111111111111",
		"bbbbbbbbbbbbbbbb2222222222222222",
		"default",
		udpSrv.LocalAddr().String(),
		udpSrv.LocalAddr().(*net.UDPAddr),
		"127.0.0.1",
		cfg,
		nil,
		onClosed,
	)
	if err != nil {
		t.Fatalf("NewSessionWithAddr: %v", err)
	}
	t.Cleanup(func() { s.Close("test cleanup") })
	return s
}

func readTestFrame(t *testing.T, ws *websocket.Conn, timeout time.Duration) protocol.Frame {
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

func TestSessionInSessionReplayOverflowClosesWithReason2(t *testing.T) {
	s := newTestSession(t, 2, nil)
	s.replayBuf.Push([]byte{0x01, 1})
	s.replayBuf.Push([]byte{0x01, 2})
	s.replayBuf.Push([]byte{0x01, 3}) // evicts seq=1

	srvWS, cliWS := newTestWSPair(t)
	if _, err := s.AttachWS(srvWS, 0, "127.0.0.1", false); err != nil {
		t.Fatalf("AttachWS: %v", err)
	}

	fr := readTestFrame(t, cliWS, 2*time.Second)
	if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonResumeIncomplete {
		t.Fatalf("expected CLOSE(reason=%d), got %+v", protocol.CloseReasonResumeIncomplete, fr)
	}
	if !s.IsClosed() {
		t.Fatal("expected session to be closed after pre-welcome replay overflow")
	}
}

func TestSessionActiveWriterReplayOverflowAfterWelcome(t *testing.T) {
	s := newTestSession(t, 2, nil)
	srvWS, cliWS := newTestWSPair(t)
	if _, err := s.AttachWS(srvWS, 0, "127.0.0.1", false); err != nil {
		t.Fatalf("AttachWS: %v", err)
	}

	w := readTestFrame(t, cliWS, 2*time.Second)
	if w.Type != protocol.TypeWelcome {
		t.Fatalf("expected WELCOME first, got %+v", w)
	}

	// Atomically push 3 frames under replayBuf.mu so seq=1 is guaranteed evicted
	// before wsWriterLoop observes any of them (deterministic post-WELCOME overflow).
	s.replayBuf.mu.Lock()
	for i := byte(1); i <= 3; i++ {
		seq := s.replayBuf.nextSeq
		s.replayBuf.nextSeq++
		if s.replayBuf.count >= s.replayBuf.maxFrames {
			s.replayBuf.evictHeadLocked()
		}
		tail := (s.replayBuf.head + s.replayBuf.count) % len(s.replayBuf.ring)
		payload := []byte{0x01, i}
		s.replayBuf.ring[tail] = ReplayItem{Seq: seq, Payload: payload}
		s.replayBuf.count++
		s.replayBuf.curBytes += len(payload)
	}
	s.replayBuf.mu.Unlock()
	s.signalWriter()

	fr := readTestFrame(t, cliWS, 2*time.Second)
	if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonResumeIncomplete {
		t.Fatalf("expected CLOSE(reason=%d) after active overflow, got %+v", protocol.CloseReasonResumeIncomplete, fr)
	}
	select {
	case <-s.done:
	case <-time.After(2 * time.Second):
		t.Fatal("expected session to be closed after active replay overflow")
	}
	if !s.IsClosed() {
		t.Fatal("expected session to be closed after active replay overflow")
	}
}

func TestSessionTakeoverClearsUnreliableQueue(t *testing.T) {
	s := newTestSession(t, 16, nil)
	srvWS1, _ := newTestWSPair(t)
	srvWS2, cliWS2 := newTestWSPair(t)

	if _, err := s.AttachWS(srvWS1, 0, "127.0.0.1", false); err != nil {
		t.Fatalf("AttachWS ws1: %v", err)
	}

	s.unreliableQueue.Enqueue([]byte{0x00, 1})
	s.unreliableQueue.Enqueue([]byte{0x00, 2})
	if s.unreliableQueue.Len() != 2 {
		t.Fatalf("expected 2 queued unreliable frames, got %d", s.unreliableQueue.Len())
	}

	if _, err := s.AttachWS(srvWS2, 0, "127.0.0.1", true); err != nil {
		t.Fatalf("AttachWS ws2: %v", err)
	}

	w2 := readTestFrame(t, cliWS2, 2*time.Second)
	if w2.Type != protocol.TypeWelcome || (w2.Flags&protocol.WelcomeFlagResumed) == 0 {
		t.Fatalf("expected resumed welcome on ws2, got %+v", w2)
	}
	if s.unreliableQueue.Len() != 0 {
		t.Fatalf("expected unreliableQueue cleared on direct takeover, got len=%d", s.unreliableQueue.Len())
	}
	if s.DroppedUnreliable() < 2 {
		t.Fatalf("expected droppedUnreliable >= 2, got %d", s.DroppedUnreliable())
	}
}

func TestSessionConcurrentOverflowAttachDoesNotCloseReplacement(t *testing.T) {
	runIter := func(iter int) {
		udpSrv, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
		if err != nil {
			t.Fatalf("iter %d: listen udp: %v", iter, err)
		}
		defer udpSrv.Close()

		cfg := config.Default()
		cfg.ReplayMaxFrames = 2
		cfg.IdleKeepaliveSeconds = 1
		cfg.ReadTimeoutSeconds = 5
		cfg.WriteTimeoutSeconds = 5

		var closeCount atomic.Int32
		s, err := NewSessionWithAddr(
			"aaaaaaaaaaaaaaaa1111111111111111",
			"bbbbbbbbbbbbbbbb2222222222222222",
			"default",
			udpSrv.LocalAddr().String(),
			udpSrv.LocalAddr().(*net.UDPAddr),
			"127.0.0.1",
			cfg,
			nil,
			func(*Session) { closeCount.Add(1) },
		)
		if err != nil {
			t.Fatalf("iter %d: NewSessionWithAddr: %v", iter, err)
		}
		defer s.Close("test cleanup")

		s.replayBuf.Push([]byte{0x01, 1})
		s.replayBuf.Push([]byte{0x01, 2})
		s.replayBuf.Push([]byte{0x01, 3}) // evicts seq=1

		srvWS1, cliWS1 := newTestWSPair(t)
		srvWS2, cliWS2 := newTestWSPair(t)
		defer srvWS1.Close()
		defer cliWS1.Close()
		defer srvWS2.Close()
		defer cliWS2.Close()

		start := make(chan struct{})
		var wg sync.WaitGroup
		var err1, err2 error

		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, err1 = s.AttachWS(srvWS1, 0, "127.0.0.1", true)
		}()
		go func() {
			defer wg.Done()
			<-start
			_, err2 = s.AttachWS(srvWS2, 1, "127.0.0.1", true)
		}()
		close(start)
		wg.Wait()

		switch {
		case errors.Is(err1, ErrResumeIncomplete) && errors.Is(err2, ErrSessionClosed):
			// ws1 ran first: atomically marked session closed before unlocking.
			fr := readTestFrame(t, cliWS1, 2*time.Second)
			if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonResumeIncomplete {
				t.Fatalf("iter %d: expected CLOSE(reason=2) on ws1, got %+v", iter, fr)
			}
			if !s.IsClosed() || closeCount.Load() != 1 {
				t.Fatalf("iter %d: expected closed=true and closeCount=1, got closed=%v count=%d", iter, s.IsClosed(), closeCount.Load())
			}

		case err2 == nil && errors.Is(err1, ErrSessionMismatch):
			// ws2 ran first: advanced maxAckedSeq to 1; ws1 was rejected without killing ws2.
			fr := readTestFrame(t, cliWS1, 2*time.Second)
			if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonSessionMismatch {
				t.Fatalf("iter %d: expected CLOSE(reason=3) on stale ws1, got %+v", iter, fr)
			}
			w2 := readTestFrame(t, cliWS2, 2*time.Second)
			if w2.Type != protocol.TypeWelcome || (w2.Flags&protocol.WelcomeFlagResumed) == 0 {
				t.Fatalf("iter %d: expected resumed WELCOME on ws2, got %+v", iter, w2)
			}
			if s.IsClosed() || closeCount.Load() != 0 {
				t.Fatalf("iter %d: stale ws1 must not close active ws2 session (closed=%v count=%d)", iter, s.IsClosed(), closeCount.Load())
			}

		default:
			t.Fatalf("iter %d: unexpected outcome err1=%v err2=%v closed=%v closeCount=%d", iter, err1, err2, s.IsClosed(), closeCount.Load())
		}
	}

	for iter := 0; iter < 50; iter++ {
		t.Run("iter", func(t *testing.T) {
			runIter(iter)
		})
	}
}

func TestSessionStaleLowerLastAckDoesNotKillActiveReplacement(t *testing.T) {
	var closeCount atomic.Int32
	s := newTestSession(t, 2, func(*Session) { closeCount.Add(1) })
	s.replayBuf.Push([]byte{0x01, 1})
	s.replayBuf.Push([]byte{0x01, 2})
	s.replayBuf.Push([]byte{0x01, 3}) // evicts seq=1

	srvWS2, cliWS2 := newTestWSPair(t)
	if _, err := s.AttachWS(srvWS2, 1, "127.0.0.1", true); err != nil {
		t.Fatalf("AttachWS ws2: %v", err)
	}
	w2 := readTestFrame(t, cliWS2, 2*time.Second)
	if w2.Type != protocol.TypeWelcome || (w2.Flags&protocol.WelcomeFlagResumed) == 0 {
		t.Fatalf("expected resumed WELCOME on ws2, got %+v", w2)
	}

	srvWS1, cliWS1 := newTestWSPair(t)
	_, err1 := s.AttachWS(srvWS1, 0, "127.0.0.1", true)
	if !errors.Is(err1, ErrSessionMismatch) {
		t.Fatalf("expected ErrSessionMismatch for stale last_ack=0, got %v", err1)
	}
	fr := readTestFrame(t, cliWS1, 2*time.Second)
	if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonSessionMismatch {
		t.Fatalf("expected CLOSE(reason=3) on stale ws1, got %+v", fr)
	}
	if s.IsClosed() || closeCount.Load() != 0 {
		t.Fatalf("expected active ws2 session to remain alive, closed=%v closeCount=%d", s.IsClosed(), closeCount.Load())
	}
}

func TestSessionCloseWithFrameSendsServerShutdownReason4(t *testing.T) {
	s := newTestSession(t, 16, nil)
	srvWS, cliWS := newTestWSPair(t)
	if _, err := s.AttachWS(srvWS, 0, "127.0.0.1", false); err != nil {
		t.Fatalf("AttachWS: %v", err)
	}
	w := readTestFrame(t, cliWS, 2*time.Second)
	if w.Type != protocol.TypeWelcome {
		t.Fatalf("expected WELCOME, got %+v", w)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.CloseWithFrame(protocol.CloseReasonServerShutdown, "server shutdown", time.Second)
	}()

	fr := readTestFrame(t, cliWS, 2*time.Second)
	if fr.Type != protocol.TypeClose || fr.Reason != protocol.CloseReasonServerShutdown {
		t.Fatalf("expected CLOSE(reason=%d), got %+v", protocol.CloseReasonServerShutdown, fr)
	}
	<-done
	if !s.IsClosed() {
		t.Fatal("expected session closed after CloseWithFrame")
	}
}

func TestSessionUnverifiedGraceDurationCappedAtFiveSeconds(t *testing.T) {
	s := newTestSession(t, 16, nil)
	s.cfg.ResumeGraceSeconds = 45
	if got := s.detachGraceDuration(); got != unverifiedGraceMax {
		t.Fatalf("expected unverified grace=%s, got %s", unverifiedGraceMax, got)
	}

	s.cfg.ResumeGraceSeconds = 1
	if got := s.detachGraceDuration(); got != time.Second {
		t.Fatalf("expected configured shorter grace=1s, got %s", got)
	}

	s.cfg.ResumeGraceSeconds = 45
	s.hasClientTraffic.Store(true)
	if got := s.detachGraceDuration(); got != 45*time.Second {
		t.Fatalf("expected verified grace=45s after client traffic, got %s", got)
	}
}
