package relay

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/auproxy/server/internal/config"
	"github.com/auproxy/server/internal/protocol"
	"github.com/auproxy/server/internal/session"
	"github.com/gorilla/websocket"
)

// Server exposes the WebSocket tunnel endpoint and health endpoint.
type Server struct {
	cfg      *config.Config
	logger   *log.Logger
	manager  *session.Manager
	upgrader websocket.Upgrader
	mux      *http.ServeMux
}

// NewServer constructs an HTTP handler ready to serve AUProxy WebSocket tunnels.
func NewServer(cfg *config.Config, logger *log.Logger) *Server {
	s := &Server{
		cfg:     cfg,
		logger:  logger,
		manager: session.NewManager(cfg, logger),
		upgrader: websocket.Upgrader{
			ReadBufferSize:    4096,
			WriteBufferSize:   4096,
			EnableCompression: false, // Never compress high-frequency small game packets.
			CheckOrigin:       func(r *http.Request) bool { return true },
		},
		mux: http.NewServeMux(),
	}
	s.mux.HandleFunc(cfg.WsPath, s.handleTunnel)
	s.mux.HandleFunc(cfg.HealthPath, s.handleHealth)
	return s
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// CloseAll shuts down all active relay sessions cleanly.
func (s *Server) CloseAll() {
	s.manager.CloseAll()
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(s.manager.Health())
}

func (s *Server) handleTunnel(w http.ResponseWriter, r *http.Request) {
	if s.cfg.RelayToken != "" {
		got := r.Header.Get("X-Relay-Token")
		if len(got) != len(s.cfg.RelayToken) ||
			subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.RelayToken)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}

	protoVer := strings.TrimSpace(r.Header.Get("X-Protocol-Version"))
	if protoVer != "" && protoVer != protocol.ProtocolVersion {
		http.Error(w, "unsupported protocol version", http.StatusBadRequest)
		return
	}

	query := r.URL.Query()
	nodeName, udpAddr, ok := s.cfg.ResolveNode(query.Get("node"))
	if !ok {
		http.Error(w, "unknown node", http.StatusBadRequest)
		return
	}

	sid := strings.TrimSpace(query.Get("sid"))
	secret := strings.TrimSpace(r.Header.Get("X-Session-Secret"))

	var clientLastAck uint32
	if rawAck := strings.TrimSpace(query.Get("last_ack")); rawAck != "" {
		parsed, err := strconv.ParseUint(rawAck, 10, 32)
		if err != nil {
			http.Error(w, "invalid last_ack", http.StatusBadRequest)
			return
		}
		clientLastAck = uint32(parsed)
	}

	clientIP := s.extractClientIP(r)
	if err := s.manager.Precheck(sid, secret, nodeName, clientIP); err != nil {
		s.writeSessionError(w, err)
		return
	}

	ws, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	// Guarantee TCP_NODELAY on the underlying TCP socket (if not wrapped).
	if tc, ok := ws.UnderlyingConn().(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}

	sess, resumed, err := s.manager.AcquireOrResume(sid, secret, nodeName, udpAddr, clientIP)
	if err != nil {
		closeCode := websocket.ClosePolicyViolation
		if errors.Is(err, session.ErrTooManySessions) {
			closeCode = websocket.CloseTryAgainLater
		}
		_ = ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(closeCode, err.Error()))
		_ = ws.Close()
		return
	}

	readerDone, err := sess.AttachWS(ws, clientLastAck, clientIP, resumed)
	if err != nil {
		_ = ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, err.Error()))
		_ = ws.Close()
		return
	}

	// Keep the HTTP handler goroutine alive until this WebSocket attachment finishes.
	<-readerDone
}

func (s *Server) writeSessionError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, session.ErrInvalidSecret):
		http.Error(w, err.Error(), http.StatusForbidden)
	case errors.Is(err, session.ErrTooManySessions):
		http.Error(w, err.Error(), http.StatusTooManyRequests)
	case errors.Is(err, session.ErrNodeMismatch), errors.Is(err, session.ErrInvalidSession):
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}

func (s *Server) extractClientIP(r *http.Request) string {
	remoteHost := r.RemoteAddr
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		remoteHost = host
	}
	if !s.cfg.TrustProxyHeaders {
		return remoteHost
	}

	peerIP := net.ParseIP(remoteHost)
	if peerIP == nil || (!peerIP.IsLoopback() && !peerIP.IsPrivate()) {
		return remoteHost
	}

	if realIP := strings.TrimSpace(r.Header.Get("X-Real-IP")); realIP != "" {
		if parsed := net.ParseIP(realIP); parsed != nil {
			return parsed.String()
		}
	}
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first := strings.TrimSpace(strings.Split(xff, ",")[0])
		if parsed := net.ParseIP(first); parsed != nil {
			return parsed.String()
		}
	}
	return remoteHost
}
