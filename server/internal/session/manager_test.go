package session

import (
	"errors"
	"testing"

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

	s1, resumed, err := mgr.AcquireOrResume(sid1, sec1, "default", "127.0.0.1:22023", "203.0.113.1")
	if err != nil || resumed {
		t.Fatalf("expected new session, got resumed=%v err=%v", resumed, err)
	}

	// Same IP cannot open a second session
	if err := mgr.Precheck(sid2, sec2, "default", "203.0.113.1"); !errors.Is(err, ErrTooManySessions) {
		t.Fatalf("expected ErrTooManySessions per-IP, got %v", err)
	}

	// Wrong secret on resume -> ErrInvalidSecret
	if err := mgr.Precheck(sid1, sec2, "default", "203.0.113.1"); !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("expected ErrInvalidSecret, got %v", err)
	}

	// Wrong node on resume -> ErrNodeMismatch
	if err := mgr.Precheck(sid1, sec1, "hk", "203.0.113.1"); !errors.Is(err, ErrNodeMismatch) {
		t.Fatalf("expected ErrNodeMismatch, got %v", err)
	}

	// Resume from a different IP (e.g. Wi-Fi -> 4G) succeeds!
	s1Resumed, resumed, err := mgr.AcquireOrResume(sid1, sec1, "default", "127.0.0.1:22023", "203.0.113.2")
	if err != nil || !resumed || s1Resumed != s1 {
		t.Fatalf("expected resume of s1 from new IP, got resumed=%v err=%v", resumed, err)
	}

	// Old IP quota was released, so a new session from 203.0.113.1 works
	s2, resumed, err := mgr.AcquireOrResume(sid2, sec2, "default", "127.0.0.1:22023", "203.0.113.1")
	if err != nil || resumed || s2 == nil {
		t.Fatalf("expected s2 creation after s1 migrated IP, got resumed=%v err=%v", resumed, err)
	}

	// Global max_sessions (2) reached
	if err := mgr.Precheck(sid3, sec3, "default", "203.0.113.3"); !errors.Is(err, ErrTooManySessions) {
		t.Fatalf("expected global ErrTooManySessions, got %v", err)
	}

	s1.Close("test")
	s2.Close("test")
	if h := mgr.Health(); h.ActiveSessions != 0 {
		t.Fatalf("expected 0 active sessions, got %d", h.ActiveSessions)
	}
}
