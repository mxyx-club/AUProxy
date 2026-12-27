package session

import (
	"errors"
	"log"
	"sync"
	"sync/atomic"

	"github.com/auproxy/server/internal/config"
)

var (
	ErrInvalidSecret   = errors.New("invalid session secret")
	ErrNodeMismatch    = errors.New("session node mismatch")
	ErrTooManySessions = errors.New("session limit reached")
	ErrInvalidSession  = errors.New("invalid session id or secret format")
)

// HealthSnapshot reports aggregate relay metrics for /healthz.
type HealthSnapshot struct {
	Status            string            `json:"status"`
	ActiveSessions    int               `json:"active_sessions"`
	TotalCreated      uint64            `json:"total_created"`
	TotalResumed      uint64            `json:"total_resumed"`
	DroppedUnreliable uint64            `json:"dropped_unreliable"`
	Nodes             map[string]string `json:"nodes"`
}

// Manager owns active sessions, enforces global and per-IP quotas, and provides
// atomic session creation and resume validation.
type Manager struct {
	cfg    *config.Config
	logger *log.Logger

	mu       sync.Mutex
	sessions map[string]*Session
	ipCounts map[string]int

	totalCreated         atomic.Uint64
	totalResumed         atomic.Uint64
	closedDroppedCounter atomic.Uint64
}

// NewManager creates a new session manager.
func NewManager(cfg *config.Config, logger *log.Logger) *Manager {
	return &Manager{
		cfg:      cfg,
		logger:   logger,
		sessions: make(map[string]*Session),
		ipCounts: make(map[string]int),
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
func (m *Manager) Precheck(sid, secret, nodeName, clientIP string) error {
	if !ValidateHexID(sid) || !ValidateHexID(secret) {
		return ErrInvalidSession
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.sessions[sid]; ok {
		if !existing.VerifySecret(secret) {
			return ErrInvalidSecret
		}
		if existing.NodeName != nodeName {
			return ErrNodeMismatch
		}
		return nil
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
// with its own dedicated UDP socket to udpAddr.
func (m *Manager) AcquireOrResume(sid, secret, nodeName, udpAddr, clientIP string) (*Session, bool, error) {
	if !ValidateHexID(sid) || !ValidateHexID(secret) {
		return nil, false, ErrInvalidSession
	}

	m.mu.Lock()
	if existing, ok := m.sessions[sid]; ok {
		if !existing.VerifySecret(secret) {
			m.mu.Unlock()
			return nil, false, ErrInvalidSecret
		}
		if existing.NodeName != nodeName {
			m.mu.Unlock()
			return nil, false, ErrNodeMismatch
		}
		prevIP := existing.OwnerIP()
		if prevIP != clientIP {
			if m.ipCounts[clientIP] >= m.cfg.MaxSessionsPerIP {
				m.mu.Unlock()
				return nil, false, ErrTooManySessions
			}
			m.decrementIPCountLocked(prevIP)
			m.ipCounts[clientIP]++
		}
		m.mu.Unlock()
		m.totalResumed.Add(1)
		return existing, true, nil
	}

	if len(m.sessions) >= m.cfg.MaxSessions || m.ipCounts[clientIP] >= m.cfg.MaxSessionsPerIP {
		m.mu.Unlock()
		return nil, false, ErrTooManySessions
	}
	m.mu.Unlock()

	// Dial UDP socket outside mutex to avoid stalling other sessions.
	created, err := NewSession(sid, secret, nodeName, udpAddr, clientIP, m.cfg, m.logger, m.onSessionClosed)
	if err != nil {
		return nil, false, err
	}

	m.mu.Lock()
	// Re-check race in case the same sid or quota filled during DialUDP.
	if existing, ok := m.sessions[sid]; ok {
		m.mu.Unlock()
		created.onClosed = nil
		created.Close("duplicate race")
		if !existing.VerifySecret(secret) {
			return nil, false, ErrInvalidSecret
		}
		if existing.NodeName != nodeName {
			return nil, false, ErrNodeMismatch
		}
		m.totalResumed.Add(1)
		return existing, true, nil
	}
	if len(m.sessions) >= m.cfg.MaxSessions || m.ipCounts[clientIP] >= m.cfg.MaxSessionsPerIP {
		m.mu.Unlock()
		created.onClosed = nil
		created.Close("quota race")
		return nil, false, ErrTooManySessions
	}
	m.sessions[sid] = created
	m.ipCounts[clientIP]++
	m.mu.Unlock()

	created.StartUDPLoop()
	m.totalCreated.Add(1)
	return created, false, nil
}

func (m *Manager) onSessionClosed(s *Session) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if cur, ok := m.sessions[s.ID]; ok && cur == s {
		delete(m.sessions, s.ID)
		m.decrementIPCountLocked(s.OwnerIP())
		m.closedDroppedCounter.Add(s.DroppedUnreliable())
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

// Health returns a snapshot of active sessions and counters.
func (m *Manager) Health() HealthSnapshot {
	m.mu.Lock()
	active := len(m.sessions)
	dropped := m.closedDroppedCounter.Load()
	for _, s := range m.sessions {
		dropped += s.DroppedUnreliable()
	}
	m.mu.Unlock()

	nodesCopy := make(map[string]string, len(m.cfg.Nodes))
	for k, v := range m.cfg.Nodes {
		nodesCopy[k] = v
	}

	return HealthSnapshot{
		Status:            "ok",
		ActiveSessions:    active,
		TotalCreated:      m.totalCreated.Load(),
		TotalResumed:      m.totalResumed.Load(),
		DroppedUnreliable: dropped,
		Nodes:             nodesCopy,
	}
}

// CloseAll shuts down all active sessions gracefully.
func (m *Manager) CloseAll() {
	m.mu.Lock()
	list := make([]*Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		list = append(list, s)
	}
	m.mu.Unlock()

	for _, s := range list {
		s.Close("server shutdown")
	}
}
