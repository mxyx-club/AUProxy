package session

import (
	"crypto/subtle"
	"errors"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/auproxy/server/internal/config"
	"github.com/auproxy/server/internal/protocol"
	"github.com/gorilla/websocket"
)

const ackBatchThreshold = 8

// Session owns a dedicated UDP socket toward one whitelisted Impostor node
// and survives temporary WebSocket disconnects during the configured grace window.
type Session struct {
	ID       string
	Secret   string
	NodeName string
	UDPAddr  string

	cfg      *config.Config
	logger   *log.Logger
	udpConn  *net.UDPConn
	onClosed func(*Session)

	replayBuf       *ReplayBuffer
	unreliableQueue *UnreliableQueue
	writeWake       chan struct{}
	done            chan struct{}
	closeOnce       sync.Once

	mu           sync.Mutex
	closed       bool
	ownerIP      string
	activeConn   *websocket.Conn
	activeStop   chan struct{}
	connGen      uint64
	graceTimer   *time.Timer
	c2sLastSeq   uint32
	unackedC2S   int
	needsAck     bool
	resumedCount uint64

	droppedUnreliable atomic.Uint64
	udpStarted        atomic.Bool
}

// NewSession creates a session bound to a freshly dialed per-player UDP socket.
func NewSession(
	id, secret, nodeName, udpAddr, ownerIP string,
	cfg *config.Config,
	logger *log.Logger,
	onClosed func(*Session),
) (*Session, error) {
	resolved, err := net.ResolveUDPAddr("udp", udpAddr)
	if err != nil {
		return nil, err
	}
	udpConn, err := net.DialUDP("udp", nil, resolved)
	if err != nil {
		return nil, err
	}

	return &Session{
		ID:              id,
		Secret:          secret,
		NodeName:        nodeName,
		UDPAddr:         udpAddr,
		cfg:             cfg,
		logger:          logger,
		udpConn:         udpConn,
		onClosed:        onClosed,
		replayBuf:       NewReplayBuffer(cfg.ReplayMaxFrames, cfg.ReplayMaxBytes),
		unreliableQueue: NewUnreliableQueue(cfg.UnreliableQueueSize),
		writeWake:       make(chan struct{}, 1),
		done:            make(chan struct{}),
		ownerIP:         ownerIP,
	}, nil
}

// VerifySecret compares the presented secret using constant-time equality.
func (s *Session) VerifySecret(presented string) bool {
	if len(s.Secret) == 0 || len(presented) == 0 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(s.Secret), []byte(presented)) == 1
}

// LocalUDPAddr returns the dedicated local UDP endpoint seen by Impostor.
func (s *Session) LocalUDPAddr() string {
	return s.udpConn.LocalAddr().String()
}

// StartUDPLoop starts the background Impostor->buffer/WS reader once.
func (s *Session) StartUDPLoop() {
	if s.udpStarted.CompareAndSwap(false, true) {
		go s.udpReadLoop()
	}
}

// OwnerIP returns the session's registered client IP.
func (s *Session) OwnerIP() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ownerIP
}

// DroppedUnreliable returns total unreliable 0x00 packets dropped for this session.
func (s *Session) DroppedUnreliable() uint64 {
	return s.droppedUnreliable.Load()
}

// AttachWS attaches a WebSocket connection, cancels any grace timer, triggers
// WELCOME + replay from clientLastAck, and spawns single-writer/reader loops.
// It returns a channel closed when this WebSocket attachment terminates.
func (s *Session) AttachWS(ws *websocket.Conn, clientLastAck uint32, clientIP string, resumed bool) (<-chan struct{}, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errors.New("session closed")
	}

	if s.graceTimer != nil {
		s.graceTimer.Stop()
		s.graceTimer = nil
	}

	// Replace any stale attachment atomically.
	prevConn := s.activeConn
	prevStop := s.activeStop

	s.connGen++
	gen := s.connGen
	stopCh := make(chan struct{})
	s.activeConn = ws
	s.activeStop = stopCh
	s.ownerIP = clientIP
	s.needsAck = false
	s.unackedC2S = 0
	if resumed {
		s.resumedCount++
	}
	peerLastSeq := s.c2sLastSeq
	s.mu.Unlock()

	if prevStop != nil {
		close(prevStop)
	}
	if prevConn != nil {
		_ = prevConn.Close()
	}

	// Prune server->client frames already acknowledged by the client.
	s.replayBuf.Ack(clientLastAck)

	if s.logger != nil {
		action := "open"
		if resumed {
			action = "resume"
		}
		s.logger.Printf("[+] session %s: sid=%s node=%s real_ip=%s local_udp=%s last_ack=%d peer_last_seq=%d",
			action, shortID(s.ID), s.NodeName, clientIP, s.LocalUDPAddr(), clientLastAck, peerLastSeq)
	}

	readerDone := make(chan struct{})
	go s.wsWriterLoop(gen, ws, stopCh, resumed, peerLastSeq, clientLastAck)
	go s.wsReaderLoop(gen, ws, stopCh, readerDone)
	return readerDone, nil
}

// Close immediately tears down the session, its active WS, and its UDP socket.
func (s *Session) Close(reason string) {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		if s.graceTimer != nil {
			s.graceTimer.Stop()
			s.graceTimer = nil
		}
		ws := s.activeConn
		stopCh := s.activeStop
		s.activeConn = nil
		s.activeStop = nil
		ip := s.ownerIP
		s.mu.Unlock()

		if stopCh != nil {
			close(stopCh)
		}
		if ws != nil {
			_ = ws.Close()
		}
		_ = s.udpConn.Close()
		s.unreliableQueue.Clear()
		close(s.done)

		if s.onClosed != nil {
			s.onClosed(s)
		}
		if s.logger != nil {
			s.logger.Printf("[-] session closed: sid=%s node=%s real_ip=%s reason=%s dropped_unreliable=%d",
				shortID(s.ID), s.NodeName, ip, reason, s.droppedUnreliable.Load())
		}
	})
}

func (s *Session) detachWS(gen uint64, ws *websocket.Conn, cause error) {
	s.mu.Lock()
	if s.closed || s.connGen != gen {
		s.mu.Unlock()
		return
	}
	stopCh := s.activeStop
	s.activeConn = nil
	s.activeStop = nil

	// Clear stale unreliable packets so none are replayed when the client resumes.
	cleared := s.unreliableQueue.Clear()
	if cleared > 0 {
		s.droppedUnreliable.Add(uint64(cleared))
	}

	grace := time.Duration(s.cfg.ResumeGraceSeconds) * time.Second
	if s.graceTimer != nil {
		s.graceTimer.Stop()
	}
	s.graceTimer = time.AfterFunc(grace, func() {
		s.Close("resume grace expired")
	})
	ip := s.ownerIP
	s.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
	_ = ws.Close()

	if s.logger != nil {
		msg := "eof"
		if cause != nil {
			msg = cause.Error()
		}
		s.logger.Printf("[~] session detached: sid=%s real_ip=%s grace=%s cause=%s",
			shortID(s.ID), ip, grace, msg)
	}
}

func (s *Session) udpReadLoop() {
	buf := make([]byte, protocol.MaxUdpPayloadSize+1)
	for {
		n, err := s.udpConn.Read(buf)
		if err != nil {
			select {
			case <-s.done:
				return
			default:
				s.Close("udp read error: " + err.Error())
				return
			}
		}
		if n <= 0 {
			continue
		}
		if n > protocol.MaxUdpPayloadSize {
			if s.logger != nil {
				s.logger.Printf("[!] dropping oversized UDP packet (%d bytes) for sid=%s", n, shortID(s.ID))
			}
			continue
		}

		payload := buf[:n]
		if s.cfg.DropUnreliableOnCongestion && protocol.IsHazelUnreliable(payload) {
			s.mu.Lock()
			attached := s.activeConn != nil && !s.closed
			s.mu.Unlock()

			if !attached {
				s.droppedUnreliable.Add(1)
				continue
			}
			if s.unreliableQueue.Enqueue(payload) {
				s.droppedUnreliable.Add(1)
			}
			s.signalWriter()
			continue
		}

		// Sequenced packet: always retain in replay buffer (including during WS outage).
		s.replayBuf.Push(payload)
		s.signalWriter()
	}
}

func (s *Session) wsWriterLoop(
	gen uint64,
	ws *websocket.Conn,
	stopCh <-chan struct{},
	resumed bool,
	peerLastSeq uint32,
	clientLastAck uint32,
) {
	writeTimeout := time.Duration(s.cfg.WriteTimeoutSeconds) * time.Second
	keepalive := time.Duration(s.cfg.IdleKeepaliveSeconds) * time.Second

	// 1. Send WELCOME frame first.
	var flags byte
	if resumed {
		flags = protocol.WelcomeFlagResumed
	}
	welcomeRaw, err := protocol.Encode(protocol.Frame{
		Type:  protocol.TypeWelcome,
		Flags: flags,
		Ack:   peerLastSeq,
	})
	if err != nil {
		s.detachWS(gen, ws, err)
		return
	}
	_ = ws.SetWriteDeadline(time.Now().Add(writeTimeout))
	if err := ws.WriteMessage(websocket.BinaryMessage, welcomeRaw); err != nil {
		s.detachWS(gen, ws, err)
		return
	}

	sentCursor := clientLastAck
	ticker := time.NewTicker(keepalive)
	defer ticker.Stop()

	for {
		// 2. Always prioritize sequenced frames (including replays after reconnect).
		pending := s.replayBuf.ReplayAfter(sentCursor)
		if len(pending) > 0 {
			for _, item := range pending {
				select {
				case <-stopCh:
					return
				default:
				}
				ack := s.takeAckState()
				raw, encErr := protocol.Encode(protocol.Frame{
					Type:    protocol.TypeDataSequenced,
					Seq:     item.Seq,
					Ack:     ack,
					Payload: item.Payload,
				})
				if encErr != nil {
					s.detachWS(gen, ws, encErr)
					return
				}
				_ = ws.SetWriteDeadline(time.Now().Add(writeTimeout))
				if wErr := ws.WriteMessage(websocket.BinaryMessage, raw); wErr != nil {
					s.detachWS(gen, ws, wErr)
					return
				}
				sentCursor = item.Seq
			}
			continue
		}

		// 3. Emit standalone ACK when batch threshold reached.
		if ack, needed := s.consumeNeedsAck(); needed {
			if err := s.writeAck(ws, ack, writeTimeout); err != nil {
				s.detachWS(gen, ws, err)
				return
			}
			continue
		}

		// 4. Only forward unreliable 0x00 packets when no sequenced backlog exists.
		if payload, ok := s.unreliableQueue.TryDequeue(); ok {
			ack := s.takeAckState()
			raw, encErr := protocol.Encode(protocol.Frame{
				Type:    protocol.TypeDataUnreliable,
				Ack:     ack,
				Payload: payload,
			})
			if encErr != nil {
				s.detachWS(gen, ws, encErr)
				return
			}
			_ = ws.SetWriteDeadline(time.Now().Add(writeTimeout))
			if wErr := ws.WriteMessage(websocket.BinaryMessage, raw); wErr != nil {
				s.detachWS(gen, ws, wErr)
				return
			}
			continue
		}

		// 5. Wait for new outbound work, keepalive tick, or detachment.
		select {
		case <-stopCh:
			return
		case <-s.writeWake:
		case <-ticker.C:
			ack := s.takeAckState()
			if err := s.writeAck(ws, ack, writeTimeout); err != nil {
				s.detachWS(gen, ws, err)
				return
			}
			if err := ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
				s.detachWS(gen, ws, err)
				return
			}
		}
	}
}

func (s *Session) wsReaderLoop(gen uint64, ws *websocket.Conn, stopCh <-chan struct{}, done chan<- struct{}) {
	defer close(done)

	readTimeout := time.Duration(s.cfg.ReadTimeoutSeconds) * time.Second
	ws.SetReadLimit(protocol.MaxWsFrameSize)
	_ = ws.SetReadDeadline(time.Now().Add(readTimeout))
	ws.SetPongHandler(func(string) error {
		return ws.SetReadDeadline(time.Now().Add(readTimeout))
	})

	for {
		select {
		case <-stopCh:
			return
		default:
		}

		msgType, raw, err := ws.ReadMessage()
		if err != nil {
			s.detachWS(gen, ws, err)
			return
		}
		_ = ws.SetReadDeadline(time.Now().Add(readTimeout))
		if msgType != websocket.BinaryMessage {
			continue
		}

		frame, err := protocol.Decode(raw)
		if err != nil {
			s.detachWS(gen, ws, err)
			return
		}

		switch frame.Type {
		case protocol.TypeDataSequenced:
			s.replayBuf.Ack(frame.Ack)
			forward, wake := s.recordClientSeq(frame.Seq)
			if wake {
				s.signalWriter()
			}
			if forward {
				if _, wErr := s.udpConn.Write(frame.Payload); wErr != nil {
					s.Close("udp write error: " + wErr.Error())
					return
				}
			}

		case protocol.TypeDataUnreliable:
			s.replayBuf.Ack(frame.Ack)
			if _, wErr := s.udpConn.Write(frame.Payload); wErr != nil {
				s.Close("udp write error: " + wErr.Error())
				return
			}

		case protocol.TypeAck:
			s.replayBuf.Ack(frame.Ack)

		case protocol.TypeClose:
			s.Close("client close")
			return
		}
	}
}

func (s *Session) recordClientSeq(seq uint32) (forward bool, wake bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seq <= s.c2sLastSeq {
		// Duplicate frame replayed during reconnect; ignore payload, still ack.
		s.needsAck = true
		return false, true
	}
	s.c2sLastSeq = seq
	s.unackedC2S++
	if s.unackedC2S >= ackBatchThreshold {
		s.needsAck = true
		return true, true
	}
	return true, false
}

func (s *Session) takeAckState() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.needsAck = false
	s.unackedC2S = 0
	return s.c2sLastSeq
}

func (s *Session) consumeNeedsAck() (uint32, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.needsAck {
		return s.c2sLastSeq, false
	}
	s.needsAck = false
	s.unackedC2S = 0
	return s.c2sLastSeq, true
}

func (s *Session) writeAck(ws *websocket.Conn, ack uint32, timeout time.Duration) error {
	raw, err := protocol.Encode(protocol.Frame{
		Type: protocol.TypeAck,
		Ack:  ack,
	})
	if err != nil {
		return err
	}
	_ = ws.SetWriteDeadline(time.Now().Add(timeout))
	return ws.WriteMessage(websocket.BinaryMessage, raw)
}

func (s *Session) signalWriter() {
	select {
	case s.writeWake <- struct{}{}:
	default:
	}
}

func shortID(id string) string {
	if len(id) <= 8 {
		return id
	}
	return id[:8]
}
