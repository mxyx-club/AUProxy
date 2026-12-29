package relay

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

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
			WriteBufferPool:   &sync.Pool{},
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

// StartDraining rejects new sessions while allowing existing sessions to continue/resume.
func (s *Server) StartDraining() {
	s.manager.StartDraining()
}

// WaitDrained waits until all active sessions finish or ctx expires.
func (s *Server) WaitDrained(ctx context.Context) bool {
	return s.manager.WaitDrained(ctx)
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

	resumeOnly := false
	if rawResume := strings.TrimSpace(query.Get("resume")); rawResume != "" {
		switch rawResume {
		case "0", "false":
			resumeOnly = false
		case "1", "true":
			resumeOnly = true
		default:
			http.Error(w, "invalid resume flag", http.StatusBadRequest)
			return
		}
	}

	clientIP := s.extractClientIP(r)
	if err := s.manager.Precheck(sid, secret, nodeName, clientIP, resumeOnly); err != nil {
		s.writeSessionError(w, err)
		return
	}

	ws, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	// Disable Nagle and cap TCP send buffering / TCP_NOTSENT_LOWAT for low latency.
	tuneWebSocketTCPConn(ws.UnderlyingConn())

	sess, resumed, err := s.manager.AcquireOrResume(sid, secret, nodeName, udpAddr, clientIP, resumeOnly)
	if err != nil {
		if errors.Is(err, session.ErrSessionNotFound) {
			writeProtocolCloseBestEffort(ws, protocol.CloseReasonSessionMismatch, "session expired")
			_ = ws.Close()
			return
		}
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
		if errors.Is(err, session.ErrResumeIncomplete) || errors.Is(err, session.ErrSessionMismatch) {
			// AttachWS already sent binary CLOSE(reason=2 or 3) and closed the WebSocket.
			return
		}
		if errors.Is(err, session.ErrSessionClosed) {
			writeProtocolCloseBestEffort(ws, protocol.CloseReasonSessionMismatch, "session expired")
			_ = ws.Close()
			return
		}
		closeCode := websocket.CloseNormalClosure
		if errors.Is(err, session.ErrTooManySessions) {
			closeCode = websocket.CloseTryAgainLater
		}
		_ = ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(closeCode, err.Error()))
		_ = ws.Close()
		return
	}

	// Keep the HTTP handler goroutine alive until this WebSocket attachment finishes.
	<-readerDone
}

func writeProtocolCloseBestEffort(ws *websocket.Conn, reason byte, msg string) {
	var buf [protocol.MaxWsFrameSize]byte
	payload := []byte(msg)
	if len(payload) > protocol.MaxWsFrameSize-protocol.HeaderLenClose {
		payload = payload[:protocol.MaxWsFrameSize-protocol.HeaderLenClose]
	}
	n, err := protocol.EncodeTo(buf[:], protocol.Frame{
		Type:    protocol.TypeClose,
		Reason:  reason,
		Payload: payload,
	})
	if err != nil {
		return
	}
	_ = ws.SetWriteDeadline(time.Now().Add(time.Second))
	_ = ws.WriteMessage(websocket.BinaryMessage, buf[:n])
}

func (s *Server) writeSessionError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, session.ErrServerDraining):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case errors.Is(err, session.ErrSessionNotFound):
		http.Error(w, err.Error(), http.StatusGone)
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
	if !s.cfg.IsTrustedProxyIP(peerIP) {
		return remoteHost
	}

	// Prefer X-Forwarded-For right-to-left skipping trusted proxies so multi-hop
	// proxies/CDNs do not collapse all players onto an outer proxy's X-Real-IP.
	if xffValues := r.Header.Values("X-Forwarded-For"); len(xffValues) > 0 {
		var hops []string
		for _, headerVal := range xffValues {
			for _, part := range strings.Split(headerVal, ",") {
				hops = append(hops, strings.TrimSpace(part))
			}
		}
		for i := len(hops) - 1; i >= 0; i-- {
			if hops[i] == "" {
				continue
			}
			parsed := net.ParseIP(hops[i])
			if parsed == nil {
				return remoteHost
			}
			if !s.cfg.IsTrustedProxyIP(parsed) {
				return parsed.String()
			}
		}
	}
	if realIP := strings.TrimSpace(r.Header.Get("X-Real-IP")); realIP != "" {
		if parsed := net.ParseIP(realIP); parsed != nil && !s.cfg.IsTrustedProxyIP(parsed) {
			return parsed.String()
		}
	}
	return remoteHost
}
