package session

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/auproxy/server/internal/config"
)

func TestManagerQuotasAndResumeValidation(t *testing.T) {
	cfg := config.Default()
	cfg.MaxSessions = 2
	cfg.MaxSessionsPerIP = 1
	mgr := NewManager(cfg, nil)
	defer mgr.CloseAll()

	sid1 := "0123456789abcdef0123456789abcdef"
	sec1 := "fedcba9876543210fedcba9876543210"
	sid2 := "11111111111111112222222222222222"
	sec2 := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	sid3 := "33333333333333334444444444444444"
	sec3 := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	s1, resumed, err := mgr.AcquireOrResume(sid1, sec1, "default", "127.0.0.1:22023", "203.0.113.1", false)
	if err != nil || resumed {
		t.Fatalf("expected new session, got resumed=%v err=%v", resumed, err)
	}

	// Same IP cannot open a second session
	if err := mgr.Precheck(sid2, sec2, "default", "203.0.113.1", false); !errors.Is(err, ErrTooManySessions) {
		t.Fatalf("expected ErrTooManySessions per-IP, got %v", err)
	}

	// Wrong secret on resume -> ErrInvalidSecret
	if err := mgr.Precheck(sid1, sec2, "default", "203.0.113.1", true); !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("expected ErrInvalidSecret, got %v", err)
	}

	// Wrong node on resume -> ErrNodeMismatch
	if err := mgr.Precheck(sid1, sec1, "hk", "203.0.113.1", true); !errors.Is(err, ErrNodeMismatch) {
		t.Fatalf("expected ErrNodeMismatch, got %v", err)
	}

	// Resume-only check for unknown session -> ErrSessionNotFound without creating quota
	if err := mgr.Precheck(sid2, sec2, "default", "203.0.113.9", true); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound on Precheck resumeOnly, got %v", err)
	}
	if _, _, err := mgr.AcquireOrResume(sid2, sec2, "default", "127.0.0.1:22023", "203.0.113.9", true); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound on AcquireOrResume resumeOnly, got %v", err)
	}
	if mgr.IPCount("203.0.113.9") != 0 || mgr.Health().ActiveSessions != 1 {
		t.Fatalf("resumeOnly must not create sessions or IP quota, ip9=%d active=%d", mgr.IPCount("203.0.113.9"), mgr.Health().ActiveSessions)
	}

	// Resume from a different IP (e.g. Wi-Fi -> 4G): AcquireOrResume validates only;
	// IP quota must NOT migrate until CommitResume succeeds (after AttachWS validates last_ack).
	s1Resumed, resumed, err := mgr.AcquireOrResume(sid1, sec1, "default", "127.0.0.1:22023", "203.0.113.2", true)
	if err != nil || !resumed || s1Resumed != s1 {
		t.Fatalf("expected resume of s1 from new IP, got resumed=%v err=%v", resumed, err)
	}
	if mgr.IPCount("203.0.113.1") != 1 || mgr.IPCount("203.0.113.2") != 0 {
		t.Fatalf("expected IP quota unchanged before CommitResume, got ip1=%d ip2=%d", mgr.IPCount("203.0.113.1"), mgr.IPCount("203.0.113.2"))
	}
	if err := mgr.CommitResume(s1Resumed, "203.0.113.2"); err != nil {
		t.Fatalf("CommitResume failed: %v", err)
	}
	if mgr.IPCount("203.0.113.1") != 0 || mgr.IPCount("203.0.113.2") != 1 {
		t.Fatalf("expected IP quota migrated after CommitResume, got ip1=%d ip2=%d", mgr.IPCount("203.0.113.1"), mgr.IPCount("203.0.113.2"))
	}

	// Old IP quota was released, so a new session from 203.0.113.1 works
	s2, resumed, err := mgr.AcquireOrResume(sid2, sec2, "default", "127.0.0.1:22023", "203.0.113.1", false)
	if err != nil || resumed || s2 == nil {
		t.Fatalf("expected s2 creation after s1 migrated IP, got resumed=%v err=%v", resumed, err)
	}

	// Global max_sessions (2) reached
	if err := mgr.Precheck(sid3, sec3, "default", "203.0.113.3", false); !errors.Is(err, ErrTooManySessions) {
		t.Fatalf("expected global ErrTooManySessions, got %v", err)
	}

	s1.Close("test")
	s2.Close("test")
	if h := mgr.Health(); h.ActiveSessions != 0 {
		t.Fatalf("expected 0 active sessions, got %d", h.ActiveSessions)
	}
	if mgr.IPCount("203.0.113.1") != 0 || mgr.IPCount("203.0.113.2") != 0 {
		t.Fatalf("expected zero leaked IP counts, got ip1=%d ip2=%d", mgr.IPCount("203.0.113.1"), mgr.IPCount("203.0.113.2"))
	}
}

func TestManagerConcurrentCrossIPResumeAndDraining(t *testing.T) {
	cfg := config.Default()
	cfg.MaxSessions = 10
	cfg.MaxSessionsPerIP = 4
	mgr := NewManager(cfg, nil)

	sid := "aaaaaaaaaaaaaaaa0000000000000001"
	sec := "bbbbbbbbbbbbbbbb0000000000000001"

	s, resumed, err := mgr.AcquireOrResume(sid, sec, "default", "127.0.0.1:22023", "203.0.113.1", false)
	if err != nil || resumed || s == nil {
		t.Fatalf("initial acquire failed: resumed=%v err=%v", resumed, err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		ip := fmt.Sprintf("203.0.113.%d", (i%4)+1)
		go func(clientIP string) {
			defer wg.Done()
			resumedSess, _, err := mgr.AcquireOrResume(sid, sec, "default", "127.0.0.1:22023", clientIP, true)
			if err != nil {
				t.Errorf("concurrent resume failed for %s: %v", clientIP, err)
				return
			}
			if err := mgr.CommitResume(resumedSess, clientIP); err != nil {
				t.Errorf("concurrent CommitResume failed for %s: %v", clientIP, err)
			}
		}(ip)
	}
	wg.Wait()

	// Exactly one IP must hold quota == 1 across all concurrent migrations.
	totalIPQuota := 0
	for i := 1; i <= 4; i++ {
		totalIPQuota += mgr.IPCount(fmt.Sprintf("203.0.113.%d", i))
	}
	if totalIPQuota != 1 {
		t.Fatalf("expected total IP quota == 1, got %d", totalIPQuota)
	}

	// Verify stale grace-timer close guard ignores a mismatched detached generation.
	if closed := s.closeIfDetached(999, "stale grace timer"); closed || s.IsClosed() {
		t.Fatal("stale closeIfDetached must not close active or mismatched-generation session")
	}

	// CloseAll enables draining and releases every IP quota.
	mgr.CloseAll()
	for i := 1; i <= 4; i++ {
		if c := mgr.IPCount(fmt.Sprintf("203.0.113.%d", i)); c != 0 {
			t.Fatalf("expected IP count 0 after CloseAll for 203.0.113.%d, got %d", i, c)
		}
	}

	if err := mgr.Precheck("cccccccccccccccc0000000000000002", sec, "default", "203.0.113.9", false); !errors.Is(err, ErrServerDraining) {
		t.Fatalf("expected ErrServerDraining on Precheck after CloseAll, got %v", err)
	}
	if _, _, err := mgr.AcquireOrResume("cccccccccccccccc0000000000000002", sec, "default", "127.0.0.1:22023", "203.0.113.9", false); !errors.Is(err, ErrServerDraining) {
		t.Fatalf("expected ErrServerDraining on AcquireOrResume after CloseAll, got %v", err)
	}
}

func TestManagerGracefulDrainAllowsExistingResumeAndWaitDrained(t *testing.T) {
	cfg := config.Default()
	mgr := NewManager(cfg, nil)

	sid1 := "dddddddddddddddd0000000000000001"
	sec1 := "eeeeeeeeeeeeeeee0000000000000001"
	sidNew := "ffffffffffffffff0000000000000002"

	s1, resumed, err := mgr.AcquireOrResume(sid1, sec1, "default", "127.0.0.1:22023", "203.0.113.10", false)
	if err != nil || resumed || s1 == nil {
		t.Fatalf("acquire s1 failed: resumed=%v err=%v", resumed, err)
	}

	mgr.StartDraining()
	h := mgr.Health()
	if h.Status != "draining" || !h.Draining || h.ActiveSessions != 1 {
		t.Fatalf("unexpected health while draining: %+v", h)
	}

	// New sessions must be rejected with ErrServerDraining.
	if err := mgr.Precheck(sidNew, sec1, "default", "203.0.113.11", false); !errors.Is(err, ErrServerDraining) {
		t.Fatalf("expected ErrServerDraining for new session Precheck, got %v", err)
	}
	if _, _, err := mgr.AcquireOrResume(sidNew, sec1, "default", "127.0.0.1:22023", "203.0.113.11", false); !errors.Is(err, ErrServerDraining) {
		t.Fatalf("expected ErrServerDraining for new session AcquireOrResume, got %v", err)
	}

	// Existing active session must still be allowed to resume during drain.
	if err := mgr.Precheck(sid1, sec1, "default", "203.0.113.12", true); err != nil {
		t.Fatalf("expected existing session Precheck to succeed during drain, got %v", err)
	}
	got, resumed, err := mgr.AcquireOrResume(sid1, sec1, "default", "127.0.0.1:22023", "203.0.113.12", true)
	if err != nil || !resumed || got != s1 {
		t.Fatalf("expected existing session AcquireOrResume to succeed during drain, got resumed=%v err=%v", resumed, err)
	}
	if err := mgr.CommitResume(got, "203.0.113.12"); err != nil {
		t.Fatalf("expected CommitResume to succeed during drain, got %v", err)
	}

	drainedCh := make(chan bool, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go func() {
		drainedCh <- mgr.WaitDrained(ctx)
	}()

	s1.Close("match finished")
	if !<-drainedCh {
		t.Fatal("expected WaitDrained to return true once last session closed")
	}
}

func TestManagerResolveUDPAddrFallsBackToStaleCacheOnFailure(t *testing.T) {
	cfg := config.Default()
	mgr := NewManager(cfg, nil)

	staleAddr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 22023}
	key := "nonexistent.invalid.auproxy.local:22023"
	mgr.addrCacheMu.Lock()
	mgr.addrCache[key] = cachedUDPAddr{
		addr:      staleAddr,
		expiresAt: time.Now().Add(-time.Minute),
	}
	mgr.addrCacheMu.Unlock()

	got, err := mgr.resolveUDPAddr(key)
	if err != nil {
		t.Fatalf("expected stale cache fallback on DNS failure, got err=%v", err)
	}
	if got != staleAddr {
		t.Fatalf("expected cached stale addr %v, got %v", staleAddr, got)
	}
}
