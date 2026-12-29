package session

import (
	"context"
	"errors"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/auproxy/server/internal/config"
	"github.com/auproxy/server/internal/protocol"
)

const (
	nodeAddrCacheTTL      = 60 * time.Second
	nodeAddrFailRetryTTL  = 10 * time.Second
	shutdownCloseWaitTime = 500 * time.Millisecond
)

var (
	ErrInvalidSecret   = errors.New("invalid session secret")
	ErrNodeMismatch    = errors.New("session node mismatch")
	ErrTooManySessions = errors.New("session limit reached")
	ErrInvalidSession  = errors.New("invalid session id or secret format")
	ErrSessionNotFound = errors.New("session not found or expired")
	ErrServerDraining  = errors.New("server is shutting down")
)

type cachedUDPAddr struct {
	addr      *net.UDPAddr
	expiresAt time.Time
}

// HealthSnapshot reports aggregate relay metrics for /healthz.
type HealthSnapshot struct {
	Status            string            `json:"status"`
	Draining          bool              `json:"draining"`
	ActiveSessions    int               `json:"active_sessions"`
	TotalCreated      uint64            `json:"total_created"`
	TotalResumed      uint64            `json:"total_resumed"`
	DroppedUnreliable uint64            `json:"dropped_unreliable"`
	ReplayEvicted     uint64            `json:"replay_evicted"`
	Nodes             map[string]string `json:"nodes"`
}

// Manager owns active sessions, enforces global and per-IP quotas, caches
// resolved node UDP addresses, and provides atomic session creation and resume validation.
type Manager struct {
	cfg    *config.Config
	logger *log.Logger

	mu          sync.Mutex
	sessions    map[string]*Session
	sessionIPs  map[string]string // authoritative credited IP per active session
	ipCounts    map[string]int
	draining    bool
	drainNotify chan struct{}

	addrCacheMu sync.Mutex
	addrCache   map[string]cachedUDPAddr

	totalCreated         atomic.Uint64
	totalResumed         atomic.Uint64
	closedDroppedCounter atomic.Uint64
	closedEvictedCounter atomic.Uint64
}

// NewManager creates a new session manager.
func NewManager(cfg *config.Config, logger *log.Logger) *Manager {
	return &Manager{
		cfg:         cfg,
		logger:      logger,
		sessions:    make(map[string]*Session),
		sessionIPs:  make(map[string]string),
		ipCounts:    make(map[string]int),
		drainNotify: make(chan struct{}, 1),
		addrCache:   make(map[string]cachedUDPAddr),
	}
}

// ValidateHexID ensures session IDs and secrets are well-formed hex strings.
func ValidateHexID(value string) bool {
	if len(value) < 16 || len(value) > 64 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

// Precheck validates whether a create/resume request is permitted before HTTP upgrade.
func (m *Manager) Precheck(sid, secret, nodeName, clientIP string, resumeOnly bool) error {
	if !ValidateHexID(sid) || !ValidateHexID(secret) {
		return ErrInvalidSession
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.sessions[sid]; ok {
		if existing.IsClosed() {
			m.removeSessionLocked(sid, existing)
		} else {
			if !existing.VerifySecret(secret) {
				return ErrInvalidSecret
			}
			if existing.NodeName != nodeName {
				return ErrNodeMismatch
			}
			if m.sessionIPs[sid] != clientIP && m.ipCounts[clientIP] >= m.cfg.MaxSessionsPerIP {
				return ErrTooManySessions
			}
			// Allow existing active sessions to resume even during graceful draining.
			return nil
		}
	}

	if m.draining {
		return ErrServerDraining
	}
	if resumeOnly {
		return ErrSessionNotFound
	}
	if len(m.sessions) >= m.cfg.MaxSessions {
		return ErrTooManySessions
	}
	if m.ipCounts[clientIP] >= m.cfg.MaxSessionsPerIP {
		return ErrTooManySessions
	}
	return nil
}

// AcquireOrResume returns an existing validated session or creates a new one
// with its own dedicated UDP socket to udpAddr. When resumeOnly is true and no
// active session exists, it returns ErrSessionNotFound without dialing UDP.
func (m *Manager) AcquireOrResume(sid, secret, nodeName, udpAddr, clientIP string, resumeOnly bool) (*Session, bool, error) {
	if !ValidateHexID(sid) || !ValidateHexID(secret) {
		return nil, false, ErrInvalidSession
	}

	m.mu.Lock()
	if existing, ok := m.sessions[sid]; ok {
		if existing.IsClosed() {
			m.removeSessionLocked(sid, existing)
		} else {
			resumed, err := m.validateResumeLocked(sid, existing, secret, nodeName, clientIP)
			m.mu.Unlock()
			if err != nil {
				return nil, false, err
			}
			return resumed, true, nil
		}
	}

	if m.draining {
		m.mu.Unlock()
		return nil, false, ErrServerDraining
	}
	if resumeOnly {
		m.mu.Unlock()
		return nil, false, ErrSessionNotFound
	}
	if len(m.sessions) >= m.cfg.MaxSessions || m.ipCounts[clientIP] >= m.cfg.MaxSessionsPerIP {
		m.mu.Unlock()
		return nil, false, ErrTooManySessions
	}
	m.mu.Unlock()

	// Resolve and dial UDP socket outside mutex to avoid stalling other sessions.
	resolved, err := m.resolveUDPAddr(udpAddr)
	if err != nil {
		return nil, false, err
	}
	created, err := NewSessionWithAddr(sid, secret, nodeName, udpAddr, resolved, clientIP, m.cfg, m.logger, m.onSessionClosed)
	if err != nil {
		return nil, false, err
	}

	m.mu.Lock()
	// Re-check race in case the same sid or quota filled during DialUDP.
	if existing, ok := m.sessions[sid]; ok {
		if existing.IsClosed() {
			m.removeSessionLocked(sid, existing)
		} else {
			resumed, rErr := m.validateResumeLocked(sid, existing, secret, nodeName, clientIP)
			m.mu.Unlock()
			created.onClosed = nil
			created.Close("duplicate race")
			if rErr != nil {
				return nil, false, rErr
			}
			return resumed, true, nil
		}
	}

	if m.draining {
		m.mu.Unlock()
		created.onClosed = nil
		created.Close("server draining")
		return nil, false, ErrServerDraining
	}

	if len(m.sessions) >= m.cfg.MaxSessions || m.ipCounts[clientIP] >= m.cfg.MaxSessionsPerIP {
		m.mu.Unlock()
		created.onClosed = nil
		created.Close("quota race")
		return nil, false, ErrTooManySessions
	}

	created.onResume = m.CommitResume
	m.sessions[sid] = created
	m.sessionIPs[sid] = clientIP
	m.ipCounts[clientIP]++
	m.mu.Unlock()

	created.StartUDPLoop()
	m.totalCreated.Add(1)
	return created, false, nil
}

func (m *Manager) validateResumeLocked(sid string, existing *Session, secret, nodeName, clientIP string) (*Session, error) {
	if !existing.VerifySecret(secret) {
		return nil, ErrInvalidSecret
	}
	if existing.NodeName != nodeName {
		return nil, ErrNodeMismatch
	}
	if m.sessionIPs[sid] != clientIP && m.ipCounts[clientIP] >= m.cfg.MaxSessionsPerIP {
		return nil, ErrTooManySessions
	}
	return existing, nil
}

// CommitResume atomically migrates IP quota and increments total_resumed after
// Session.AttachWS confirms the incoming resume request is valid and non-stale.
// Existing active sessions may still commit resume during graceful draining.
func (m *Manager) CommitResume(s *Session, clientIP string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	cur, ok := m.sessions[s.ID]
	if !ok || cur != s || s.IsClosed() {
		return ErrSessionClosed
	}
	if err := m.migrateIPLocked(s.ID, s, clientIP); err != nil {
		return err
	}
	m.totalResumed.Add(1)
	return nil
}

func (m *Manager) migrateIPLocked(sid string, sess *Session, newIP string) error {
	prevIP := m.sessionIPs[sid]
	if prevIP == newIP {
		return nil
	}
	if m.ipCounts[newIP] >= m.cfg.MaxSessionsPerIP {
		return ErrTooManySessions
	}
	if prevIP != "" {
		m.decrementIPCountLocked(prevIP)
	}
	m.ipCounts[newIP]++
	m.sessionIPs[sid] = newIP
	sess.SetOwnerIP(newIP)
	return nil
}

func (m *Manager) onSessionClosed(s *Session) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.removeSessionLocked(s.ID, s)
}

func (m *Manager) removeSessionLocked(sid string, s *Session) {
	if cur, ok := m.sessions[sid]; ok && cur == s {
		delete(m.sessions, sid)
		if creditedIP, exists := m.sessionIPs[sid]; exists {
			delete(m.sessionIPs, sid)
			m.decrementIPCountLocked(creditedIP)
		}
		m.closedDroppedCounter.Add(s.DroppedUnreliable())
		m.closedEvictedCounter.Add(s.ReplayEvicted())
		if len(m.sessions) == 0 {
			m.notifyDrainLocked()
		}
	}
}

func (m *Manager) notifyDrainLocked() {
	select {
	case m.drainNotify <- struct{}{}:
	default:
	}
}

func (m *Manager) decrementIPCountLocked(ip string) {
	n := m.ipCounts[ip]
	if n <= 1 {
		delete(m.ipCounts, ip)
	} else {
		m.ipCounts[ip] = n - 1
	}
}

func (m *Manager) resolveUDPAddr(udpAddr string) (*net.UDPAddr, error) {
	now := time.Now()
	m.addrCacheMu.Lock()
	cached, hasCached := m.addrCache[udpAddr]
	if hasCached && now.Before(cached.expiresAt) {
		m.addrCacheMu.Unlock()
		return cached.addr, nil
	}
	m.addrCacheMu.Unlock()

	resolved, err := config.ResolveUDPAddrWithTimeout(udpAddr, 3*time.Second)
	if err != nil {
		// Fall back to last-known-good resolved address if DNS fails after TTL expiry.
		if hasCached && cached.addr != nil {
			m.addrCacheMu.Lock()
			if cur, ok := m.addrCache[udpAddr]; !ok || !now.Before(cur.expiresAt) {
				m.addrCache[udpAddr] = cachedUDPAddr{
					addr:      cached.addr,
					expiresAt: now.Add(nodeAddrFailRetryTTL),
				}
			}
			m.addrCacheMu.Unlock()
			return cached.addr, nil
		}
		return nil, err
	}

	m.addrCacheMu.Lock()
	m.addrCache[udpAddr] = cachedUDPAddr{
		addr:      resolved,
		expiresAt: now.Add(nodeAddrCacheTTL),
	}
	m.addrCacheMu.Unlock()
	return resolved, nil
}

// StartDraining marks the manager as draining (rejecting new sessions with 503
// while allowing existing active sessions to finish and resume across glitches).
func (m *Manager) StartDraining() {
	m.mu.Lock()
	m.draining = true
	if len(m.sessions) == 0 {
		m.notifyDrainLocked()
	}
	m.mu.Unlock()
}

// WaitDrained blocks until all active sessions have closed or ctx expires.
// Returns true if active_sessions reached 0 before ctx ended.
func (m *Manager) WaitDrained(ctx context.Context) bool {
	for {
		m.mu.Lock()
		empty := len(m.sessions) == 0
		m.mu.Unlock()
		if empty {
			return true
		}
		select {
		case <-m.drainNotify:
		case <-ctx.Done():
			return false
		}
	}
}

// IPCount returns the currently credited active session count for ip.
func (m *Manager) IPCount(ip string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ipCounts[ip]
}

// Health returns a snapshot of active sessions and counters.
func (m *Manager) Health() HealthSnapshot {
	m.mu.Lock()
	active := len(m.sessions)
	draining := m.draining
	dropped := m.closedDroppedCounter.Load()
	evicted := m.closedEvictedCounter.Load()
	for _, s := range m.sessions {
		dropped += s.DroppedUnreliable()
		evicted += s.ReplayEvicted()
	}
	m.mu.Unlock()

	nodesCopy := make(map[string]string, len(m.cfg.Nodes))
	for k, v := range m.cfg.Nodes {
		nodesCopy[k] = v
	}

	status := "ok"
	if draining {
		status = "draining"
	}

	return HealthSnapshot{
		Status:            status,
		Draining:          draining,
		ActiveSessions:    active,
		TotalCreated:      m.totalCreated.Load(),
		TotalResumed:      m.totalResumed.Load(),
		DroppedUnreliable: dropped,
		ReplayEvicted:     evicted,
		Nodes:             nodesCopy,
	}
}

// CloseAll marks the manager as draining (rejecting new sessions), notifies all
// active sessions with CLOSE(reason=4), and closes every session concurrently.
func (m *Manager) CloseAll() {
	m.mu.Lock()
	m.draining = true
	list := make([]*Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		list = append(list, s)
	}
	m.mu.Unlock()

	var wg sync.WaitGroup
	for _, s := range list {
		wg.Add(1)
		go func(sess *Session) {
			defer wg.Done()
			sess.CloseWithFrame(protocol.CloseReasonServerShutdown, "server shutdown", shutdownCloseWaitTime)
		}(s)
	}
	wg.Wait()
}
