package session

import (
	"crypto/subtle"
	"errors"
	"io"
	"log"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/auproxy/server/internal/config"
	"github.com/auproxy/server/internal/protocol"
	"github.com/gorilla/websocket"
)

const (
	ackBatchThreshold           = 8
	udpSocketBufBytes           = 256 * 1024
	unverifiedGraceMax          = 5 * time.Second
	congestionMinFrames         = 16
	congestionMinBytes          = 16 * 1024
	congestionMinAge            = 250 * time.Millisecond
	CloseReasonResumeIncomplete = protocol.CloseReasonResumeIncomplete
	CloseReasonSessionMismatch  = protocol.CloseReasonSessionMismatch
	CloseReasonServerShutdown   = protocol.CloseReasonServerShutdown
)

var (
	ErrSessionClosed    = errors.New("session closed")
	ErrResumeIncomplete = errors.New("session replay buffer overflowed")
	ErrSessionMismatch  = errors.New("session state mismatch")
)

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
	onResume func(*Session, string) error
	onClosed func(*Session)

	replayBuf       *ReplayBuffer
	unreliableQueue *UnreliableQueue
	writeWake       chan struct{}
	done            chan struct{}

	// ingressMu serializes wsReaderLoop side effects against AttachWS generation
	// replacement. Strict lock order: ingressMu -> Manager.mu -> mu -> replayBuf.mu / unreliableQueue.mu.
	// onClosed is always called outside all locks.
	ingressMu sync.Mutex

	mu                sync.Mutex
	closed            bool
	ownerIP           string
	activeConn        *websocket.Conn
	activeStop        chan struct{}
	connGen           uint64
	graceTimer        *time.Timer
	resumedCount      uint64
	closeFramePending bool
	closeFrameReason  byte
	closeFrameMsg     string

	// Lock-free hot-path state.
	wsAttached            atomic.Bool
	c2sLastSeq            atomic.Uint32
	unackedC2S            atomic.Int32
	needsAck              atomic.Bool
	droppedUnreliable     atomic.Uint64
	udpStarted            atomic.Bool
	hasClientTraffic      atomic.Bool
	closeFramePendingFlag atomic.Bool
}

// NewSession resolves udpAddr with a bounded timeout and creates a session bound
// to a freshly dialed per-player UDP socket.
func NewSession(
	id, secret, nodeName, udpAddr, ownerIP string,
	cfg *config.Config,
	logger *log.Logger,
	onClosed func(*Session),
) (*Session, error) {
	resolved, err := config.ResolveUDPAddrWithTimeout(udpAddr, 3*time.Second)
	if err != nil {
		return nil, err
	}
	return NewSessionWithAddr(id, secret, nodeName, udpAddr, resolved, ownerIP, cfg, logger, onClosed)
}

// NewSessionWithAddr creates a session bound to a freshly dialed per-player UDP socket
// using a pre-resolved destination address.
func NewSessionWithAddr(
	id, secret, nodeName, udpAddr string,
	resolved *net.UDPAddr,
	ownerIP string,
	cfg *config.Config,
	logger *log.Logger,
	onClosed func(*Session),
) (*Session, error) {
	udpConn, err := net.DialUDP("udp", nil, resolved)
	if err != nil {
		return nil, err
	}
	_ = udpConn.SetReadBuffer(udpSocketBufBytes)
	_ = udpConn.SetWriteBuffer(udpSocketBufBytes)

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

// SetOwnerIP updates the session's recorded client IP (used for logging alongside Manager's authoritative map).
func (s *Session) SetOwnerIP(ip string) {
	s.mu.Lock()
	s.ownerIP = ip
	s.mu.Unlock()
}

// IsClosed reports whether the session has been permanently closed.
func (s *Session) IsClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// DroppedUnreliable returns total unreliable 0x00 packets dropped for this session.
func (s *Session) DroppedUnreliable() uint64 {
	return s.droppedUnreliable.Load()
}

// ReplayEvicted returns total sequenced frames evicted from this session's replay buffer.
func (s *Session) ReplayEvicted() uint64 {
	return s.replayBuf.Evicted()
}

// AttachWS attaches a WebSocket connection, cancels any grace timer, triggers
// WELCOME + replay from effectiveAck, and spawns single-writer/reader loops.
// It returns a channel closed when this WebSocket attachment terminates.
func (s *Session) AttachWS(ws *websocket.Conn, clientLastAck uint32, clientIP string, resumed bool) (<-chan struct{}, error) {
	s.ingressMu.Lock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.ingressMu.Unlock()
		return nil, ErrSessionClosed
	}

	effectiveAck := uint32(0)
	if resumed {
		lastAssigned := s.replayBuf.LastAssignedSeq()
		if clientLastAck > lastAssigned {
			cleanup := s.beginCloseLocked("session state mismatch")
			s.mu.Unlock()
			s.ingressMu.Unlock()

			if s.logger != nil {
				s.logger.Printf("[!] session state mismatch: sid=%s node=%s last_ack=%d last_assigned=%d",
					shortID(s.ID), s.NodeName, clientLastAck, lastAssigned)
			}
			s.sendCloseBestEffort(ws, protocol.CloseReasonSessionMismatch, "session state mismatch")
			_ = ws.Close()
			s.finishClose(cleanup)
			return nil, ErrSessionMismatch
		}
		if maxAcked := s.replayBuf.MaxAckedSeq(); clientLastAck < maxAcked {
			// Delayed/stale reconnect carrying an older last_ack than already confirmed on this session.
			// Reject only this incoming WS without tearing down the active session.
			s.mu.Unlock()
			s.ingressMu.Unlock()

			if s.logger != nil {
				s.logger.Printf("[!] rejecting stale resume: sid=%s node=%s client_last_ack=%d max_acked=%d",
					shortID(s.ID), s.NodeName, clientLastAck, maxAcked)
			}
			s.sendCloseBestEffort(ws, protocol.CloseReasonSessionMismatch, "stale reconnect")
			_ = ws.Close()
			return nil, ErrSessionMismatch
		}

		effectiveAck = clientLastAck
		if s.replayBuf.HasEvictedAfter(effectiveAck) {
			maxEvicted := s.replayBuf.MaxEvictedSeq()
			cleanup := s.beginCloseLocked("replay buffer overflow")
			s.mu.Unlock()
			s.ingressMu.Unlock()

			if s.logger != nil {
				s.logger.Printf("[!] session resume incomplete: sid=%s node=%s last_ack=%d max_evicted=%d",
					shortID(s.ID), s.NodeName, effectiveAck, maxEvicted)
			}
			s.sendCloseBestEffort(ws, protocol.CloseReasonResumeIncomplete, "replay buffer overflow")
			_ = ws.Close()
			s.finishClose(cleanup)
			return nil, ErrResumeIncomplete
		}
	}
	s.mu.Unlock()

	if resumed && s.onResume != nil {
		if err := s.onResume(s, clientIP); err != nil {
			s.ingressMu.Unlock()
			return nil, err
		}
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.ingressMu.Unlock()
		return nil, ErrSessionClosed
	}
	if resumed {
		if evicted, maxEvicted := s.replayBuf.AckChecked(effectiveAck); evicted {
			cleanup := s.beginCloseLocked("replay buffer overflow")
			s.mu.Unlock()
			s.ingressMu.Unlock()

			if s.logger != nil {
				s.logger.Printf("[!] session resume incomplete: sid=%s node=%s last_ack=%d max_evicted=%d",
					shortID(s.ID), s.NodeName, effectiveAck, maxEvicted)
			}
			s.sendCloseBestEffort(ws, protocol.CloseReasonResumeIncomplete, "replay buffer overflow")
			_ = ws.Close()
			s.finishClose(cleanup)
			return nil, ErrResumeIncomplete
		}
	}

	if s.graceTimer != nil {
		s.graceTimer.Stop()
		s.graceTimer = nil
	}

	// Replace any stale attachment atomically and clear stale unreliable packets.
	prevConn := s.activeConn
	prevStop := s.activeStop
	if resumed || prevConn != nil {
		if cleared := s.unreliableQueue.Clear(); cleared > 0 {
			s.droppedUnreliable.Add(uint64(cleared))
		}
	}

	s.connGen++
	gen := s.connGen
	stopCh := make(chan struct{})
	s.activeConn = ws
	s.activeStop = stopCh
	s.closeFramePending = false
	s.closeFrameReason = 0
	s.closeFrameMsg = ""
	s.closeFramePendingFlag.Store(false)
	s.ownerIP = clientIP
	s.wsAttached.Store(true)
	s.needsAck.Store(false)
	s.unackedC2S.Store(0)
	if resumed {
		s.resumedCount++
	}
	peerLastSeq := s.c2sLastSeq.Load()
	s.mu.Unlock()
	s.ingressMu.Unlock()

	if prevStop != nil {
		close(prevStop)
	}
	if prevConn != nil {
		_ = prevConn.Close()
	}

	if s.logger != nil {
		action := "open"
		if resumed {
			action = "resume"
		}
		s.logger.Printf("[+] session %s: sid=%s node=%s real_ip=%s local_udp=%s last_ack=%d effective_ack=%d peer_last_seq=%d",
			action, shortID(s.ID), s.NodeName, clientIP, s.LocalUDPAddr(), clientLastAck, effectiveAck, peerLastSeq)
	}

	readerDone := make(chan struct{})
	go s.wsWriterLoop(gen, ws, stopCh, resumed, peerLastSeq, effectiveAck)
	go s.wsReaderLoop(gen, ws, stopCh, readerDone)
	return readerDone, nil
}

// Close immediately tears down the session, its active WS, and its UDP socket.
func (s *Session) Close(reason string) {
	s.closeInternal(reason, nil)
}

func (s *Session) closeIfDetached(expectedGen uint64, reason string) bool {
	return s.closeInternal(reason, func() bool {
		return s.activeConn == nil && s.connGen == expectedGen
	})
}

func (s *Session) closeIfGen(expectedGen uint64, reason string) bool {
	return s.closeInternal(reason, func() bool {
		return s.connGen == expectedGen
	})
}

func (s *Session) isCurrentGen(gen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && s.connGen == gen
}

type closeCleanup struct {
	ws     *websocket.Conn
	stopCh chan struct{}
	ip     string
	reason string
}

func (s *Session) beginCloseLocked(reason string) closeCleanup {
	s.closed = true
	s.wsAttached.Store(false)
	s.closeFramePending = false
	s.closeFrameReason = 0
	s.closeFrameMsg = ""
	s.closeFramePendingFlag.Store(false)
	if s.graceTimer != nil {
		s.graceTimer.Stop()
		s.graceTimer = nil
	}
	cleanup := closeCleanup{
		ws:     s.activeConn,
		stopCh: s.activeStop,
		ip:     s.ownerIP,
		reason: reason,
	}
	s.activeConn = nil
	s.activeStop = nil
	return cleanup
}

func (s *Session) finishClose(c closeCleanup) {
	if c.stopCh != nil {
		close(c.stopCh)
	}
	if c.ws != nil {
		_ = c.ws.Close()
	}
	_ = s.udpConn.Close()
	if cleared := s.unreliableQueue.Clear(); cleared > 0 {
		s.droppedUnreliable.Add(uint64(cleared))
	}
	close(s.done)

	// Always invoke callback outside s.mu / ingressMu to preserve Manager.mu -> Session.mu lock order.
	if s.onClosed != nil {
		s.onClosed(s)
	}
	if s.logger != nil {
		s.logger.Printf("[-] session closed: sid=%s node=%s real_ip=%s reason=%s dropped_unreliable=%d replay_evicted=%d",
			shortID(s.ID), s.NodeName, c.ip, c.reason, s.droppedUnreliable.Load(), s.replayBuf.Evicted())
	}
}

func (s *Session) pendingCloseFrame(gen uint64) (byte, string, bool) {
	if !s.closeFramePendingFlag.Load() {
		return 0, "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.connGen != gen || !s.closeFramePending {
		return 0, "", false
	}
	return s.closeFrameReason, s.closeFrameMsg, true
}

func (s *Session) requestCloseWithFrame(gen uint64, reason byte, msg string) bool {
	s.mu.Lock()
	if s.closed || s.connGen != gen {
		s.mu.Unlock()
		return false
	}
	if s.activeConn == nil {
		cleanup := s.beginCloseLocked(msg)
		s.mu.Unlock()
		s.finishClose(cleanup)
		return false
	}
	s.closeFramePending = true
	s.closeFrameReason = reason
	s.closeFrameMsg = msg
	s.closeFramePendingFlag.Store(true)
	s.mu.Unlock()
	s.signalWriter()
	return true
}

// CloseWithFrame asks the active single-writer loop to emit a protocol CLOSE frame
// before tearing down the session, falling back to immediate Close after waitTimeout.
func (s *Session) CloseWithFrame(reason byte, msg string, waitTimeout time.Duration) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if s.activeConn == nil {
		cleanup := s.beginCloseLocked(msg)
		s.mu.Unlock()
		s.finishClose(cleanup)
		return
	}
	s.closeFramePending = true
	s.closeFrameReason = reason
	s.closeFrameMsg = msg
	s.closeFramePendingFlag.Store(true)
	s.mu.Unlock()
	s.signalWriter()

	if waitTimeout <= 0 {
		waitTimeout = 500 * time.Millisecond
	}
	select {
	case <-s.done:
	case <-time.After(waitTimeout):
		s.Close(msg)
	}
}

func (s *Session) closeInternal(reason string, guard func() bool) bool {
	s.mu.Lock()
	if s.closed || (guard != nil && !guard()) {
		s.mu.Unlock()
		return false
	}
	cleanup := s.beginCloseLocked(reason)
	s.mu.Unlock()

	s.finishClose(cleanup)
	return true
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
	s.wsAttached.Store(false)

	// Clear stale unreliable packets so none are replayed when the client resumes.
	cleared := s.unreliableQueue.Clear()
	if cleared > 0 {
		s.droppedUnreliable.Add(uint64(cleared))
	}

	grace := s.detachGraceDuration()
	if s.graceTimer != nil {
		s.graceTimer.Stop()
	}
	detachedGen := gen
	s.graceTimer = time.AfterFunc(grace, func() {
		s.closeIfDetached(detachedGen, "resume grace expired")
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
	var lastLoggedEvicted uint64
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
			if !s.wsAttached.Load() || s.replayBuf.IsCongested(congestionMinFrames, congestionMinBytes, congestionMinAge) {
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
		_, evictedAfter, maxEvicted := s.replayBuf.PushWithStats(payload)
		if evictedAfter > lastLoggedEvicted && (lastLoggedEvicted == 0 || evictedAfter-lastLoggedEvicted >= 64) {
			lastLoggedEvicted = evictedAfter
			if s.logger != nil {
				s.logger.Printf("[!] replay buffer overflow: sid=%s node=%s evicted=%d max_evicted_seq=%d",
					shortID(s.ID), s.NodeName, evictedAfter, maxEvicted)
			}
		}
		s.signalWriter()
	}
}

func (s *Session) wsWriterLoop(
	gen uint64,
	ws *websocket.Conn,
	stopCh <-chan struct{},
	resumed bool,
	peerLastSeq uint32,
	effectiveAck uint32,
) {
	writeTimeout := time.Duration(s.cfg.WriteTimeoutSeconds) * time.Second
	writeDeadlineRefresh := clampDuration(writeTimeout/5, 100*time.Millisecond, 2*time.Second)
	keepalive := time.Duration(s.cfg.IdleKeepaliveSeconds) * time.Second
	unreliableTTL := time.Duration(s.cfg.UnreliableTTLMs) * time.Millisecond

	var writeBuf [protocol.MaxWsFrameSize]byte
	pending := make([]ReplayItem, 0, 16)
	var lastWriteDeadline time.Time

	refreshWriteDeadline := func() {
		now := time.Now()
		if now.Sub(lastWriteDeadline) >= writeDeadlineRefresh {
			_ = ws.SetWriteDeadline(now.Add(writeTimeout))
			lastWriteDeadline = now
		}
	}

	handleWriteErr := func(err error) {
		if _, msg, closing := s.pendingCloseFrame(gen); closing {
			s.closeIfGen(gen, msg)
			return
		}
		s.detachWS(gen, ws, err)
	}

	// Guard against eviction occurring between AttachWS releasing locks and WELCOME emission.
	if s.replayBuf.HasEvictedAfter(effectiveAck) {
		if s.logger != nil {
			s.logger.Printf("[!] replay overflow before welcome: sid=%s node=%s effective_ack=%d max_evicted=%d",
				shortID(s.ID), s.NodeName, effectiveAck, s.replayBuf.MaxEvictedSeq())
		}
		s.sendCloseBestEffort(ws, protocol.CloseReasonResumeIncomplete, "replay buffer overflow")
		s.closeIfGen(gen, "replay buffer overflow")
		return
	}

	// 1. Send WELCOME frame first.
	var flags byte
	if resumed {
		flags = protocol.WelcomeFlagResumed
	}
	nWelcome, err := protocol.EncodeTo(writeBuf[:], protocol.Frame{
		Type:  protocol.TypeWelcome,
		Flags: flags,
		Ack:   peerLastSeq,
	})
	if err != nil {
		handleWriteErr(err)
		return
	}
	refreshWriteDeadline()
	if err := ws.WriteMessage(websocket.BinaryMessage, writeBuf[:nWelcome]); err != nil {
		handleWriteErr(err)
		return
	}

	sentCursor := effectiveAck
	lastSend := time.Now()
	idleTimer := time.NewTimer(keepalive)
	defer idleTimer.Stop()

	sendIdleKeepalive := func() bool {
		ack := s.takeAckState()
		refreshWriteDeadline()
		if err := s.writeAckInto(ws, writeBuf[:], ack); err != nil {
			handleWriteErr(err)
			return false
		}
		if err := ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
			handleWriteErr(err)
			return false
		}
		lastSend = time.Now()
		return true
	}

	for {
		if reason, msg, closing := s.pendingCloseFrame(gen); closing {
			s.sendCloseBestEffort(ws, reason, msg)
			s.closeIfGen(gen, msg)
			return
		}

		// 2. Always prioritize sequenced frames (including replays after reconnect).
		var gap bool
		var maxEvicted uint32
		pending, gap, maxEvicted = s.replayBuf.ReplayAfterCheckedInto(sentCursor, pending)
		if gap {
			if s.logger != nil {
				s.logger.Printf("[!] active session replay overflow: sid=%s node=%s sent_cursor=%d max_evicted=%d",
					shortID(s.ID), s.NodeName, sentCursor, maxEvicted)
			}
			s.sendCloseBestEffort(ws, protocol.CloseReasonResumeIncomplete, "replay buffer overflow")
			s.closeIfGen(gen, "replay buffer overflow")
			return
		}
		if len(pending) > 0 {
			for _, item := range pending {
				if reason, msg, closing := s.pendingCloseFrame(gen); closing {
					s.sendCloseBestEffort(ws, reason, msg)
					s.closeIfGen(gen, msg)
					return
				}
				select {
				case <-stopCh:
					return
				default:
				}
				ack := s.takeAckState()
				n, encErr := protocol.EncodeTo(writeBuf[:], protocol.Frame{
					Type:    protocol.TypeDataSequenced,
					Seq:     item.Seq,
					Ack:     ack,
					Payload: item.Payload,
				})
				if encErr != nil {
					handleWriteErr(encErr)
					return
				}
				refreshWriteDeadline()
				if wErr := ws.WriteMessage(websocket.BinaryMessage, writeBuf[:n]); wErr != nil {
					handleWriteErr(wErr)
					return
				}
				sentCursor = item.Seq
				lastSend = time.Now()
			}
			continue
		}

		// 3. Forward fresh unreliable 0x00 packets before standalone ACK so the ACK is piggybacked.
		payload, expired, ok := s.unreliableQueue.TryDequeueFresh(unreliableTTL)
		if expired > 0 {
			s.droppedUnreliable.Add(uint64(expired))
		}
		if ok {
			ack := s.takeAckState()
			n, encErr := protocol.EncodeTo(writeBuf[:], protocol.Frame{
				Type:    protocol.TypeDataUnreliable,
				Ack:     ack,
				Payload: payload,
			})
			ReleaseUnreliableBuffer(payload)
			if encErr != nil {
				handleWriteErr(encErr)
				return
			}
			refreshWriteDeadline()
			if wErr := ws.WriteMessage(websocket.BinaryMessage, writeBuf[:n]); wErr != nil {
				handleWriteErr(wErr)
				return
			}
			lastSend = time.Now()
			continue
		}

		// 4. Emit standalone ACK when batch threshold reached and no data frame is waiting.
		if ack, needed := s.consumeNeedsAck(); needed {
			refreshWriteDeadline()
			if err := s.writeAckInto(ws, writeBuf[:], ack); err != nil {
				handleWriteErr(err)
				return
			}
			lastSend = time.Now()
			continue
		}

		// 5. Wait for new outbound work, true idle keepalive expiration, or detachment.
		remaining := keepalive - time.Since(lastSend)
		if remaining <= 0 {
			if !sendIdleKeepalive() {
				return
			}
			continue
		}
		if !idleTimer.Stop() {
			select {
			case <-idleTimer.C:
			default:
			}
		}
		idleTimer.Reset(remaining)

		select {
		case <-stopCh:
			return
		case <-s.writeWake:
		case <-idleTimer.C:
			if time.Since(lastSend) < keepalive {
				continue
			}
			if !sendIdleKeepalive() {
				return
			}
		}
	}
}

func (s *Session) wsReaderLoop(gen uint64, ws *websocket.Conn, stopCh <-chan struct{}, done chan<- struct{}) {
	defer close(done)

	readTimeout := time.Duration(s.cfg.ReadTimeoutSeconds) * time.Second
	readDeadlineRefresh := clampDuration(readTimeout/4, 100*time.Millisecond, 2*time.Second)

	var lastReadDeadline atomic.Int64
	refreshReadDeadline := func(force bool) error {
		now := time.Now()
		nowNs := now.UnixNano()
		prevNs := lastReadDeadline.Load()
		if !force && prevNs != 0 && nowNs-prevNs < readDeadlineRefresh.Nanoseconds() {
			return nil
		}
		lastReadDeadline.Store(nowNs)
		return ws.SetReadDeadline(now.Add(readTimeout))
	}

	ws.SetReadLimit(protocol.MaxWsFrameSize)
	_ = refreshReadDeadline(true)
	ws.SetPongHandler(func(string) error {
		return refreshReadDeadline(true)
	})

	var readBuf [protocol.MaxWsFrameSize]byte

	for {
		select {
		case <-stopCh:
			return
		default:
		}

		n, err := readBinaryMessage(ws, readBuf[:])
		if err != nil {
			s.detachWS(gen, ws, err)
			return
		}
		_ = refreshReadDeadline(false)

		frame, err := protocol.Decode(readBuf[:n])
		if err != nil {
			s.detachWS(gen, ws, err)
			return
		}

		switch frame.Type {
		case protocol.TypeDataSequenced:
			s.ingressMu.Lock()
			if !s.isCurrentGen(gen) {
				s.ingressMu.Unlock()
				return
			}
			cur := s.c2sLastSeq.Load()
			if frame.Seq <= cur {
				// Duplicate frame replayed during reconnect; ignore payload, still ack.
				s.replayBuf.Ack(frame.Ack)
				s.needsAck.Store(true)
				s.ingressMu.Unlock()
				s.signalWriter()
				continue
			}
			if expected := nextSeq(cur); frame.Seq != expected {
				s.ingressMu.Unlock()
				if s.logger != nil {
					s.logger.Printf("[!] c2s sequence gap: sid=%s node=%s expected=%d got=%d",
						shortID(s.ID), s.NodeName, expected, frame.Seq)
				}
				if s.requestCloseWithFrame(gen, protocol.CloseReasonResumeIncomplete, "c2s sequence gap") {
					select {
					case <-stopCh:
					case <-time.After(2 * time.Second):
						s.closeIfGen(gen, "c2s sequence gap")
					}
				}
				return
			}
			s.replayBuf.Ack(frame.Ack)
			// Deliver to UDP BEFORE committing c2sLastSeq / ACK.
			if _, wErr := s.udpConn.Write(frame.Payload); wErr != nil {
				s.ingressMu.Unlock()
				s.closeIfGen(gen, "udp write error: "+wErr.Error())
				return
			}
			s.hasClientTraffic.Store(true)
			wake := s.commitClientSeq(frame.Seq)
			s.ingressMu.Unlock()
			if wake {
				s.signalWriter()
			}

		case protocol.TypeDataUnreliable:
			s.ingressMu.Lock()
			if !s.isCurrentGen(gen) {
				s.ingressMu.Unlock()
				return
			}
			s.replayBuf.Ack(frame.Ack)
			if _, wErr := s.udpConn.Write(frame.Payload); wErr != nil {
				s.ingressMu.Unlock()
				s.closeIfGen(gen, "udp write error: "+wErr.Error())
				return
			}
			s.hasClientTraffic.Store(true)
			s.ingressMu.Unlock()

		case protocol.TypeAck:
			s.ingressMu.Lock()
			if !s.isCurrentGen(gen) {
				s.ingressMu.Unlock()
				return
			}
			s.replayBuf.Ack(frame.Ack)
			s.ingressMu.Unlock()

		case protocol.TypeClose:
			s.ingressMu.Lock()
			current := s.isCurrentGen(gen)
			s.ingressMu.Unlock()
			if current {
				s.closeIfGen(gen, "client close")
			}
			return
		}
	}
}

func readBinaryMessage(ws *websocket.Conn, dst []byte) (int, error) {
	for {
		msgType, r, err := ws.NextReader()
		if err != nil {
			return 0, err
		}
		if msgType != websocket.BinaryMessage {
			_, _ = io.Copy(io.Discard, r)
			continue
		}

		total := 0
		for {
			if total >= len(dst) {
				var probe [1]byte
				pn, perr := r.Read(probe[:])
				if pn > 0 {
					return 0, protocol.ErrFrameTooLarge
				}
				if perr == io.EOF {
					return total, nil
				}
				if perr != nil {
					return 0, perr
				}
				continue
			}

			nr, rerr := r.Read(dst[total:])
			total += nr
			if rerr == io.EOF {
				return total, nil
			}
			if rerr != nil {
				return 0, rerr
			}
		}
	}
}

func (s *Session) commitClientSeq(seq uint32) (wake bool) {
	for {
		cur := s.c2sLastSeq.Load()
		if seq <= cur {
			return false
		}
		if s.c2sLastSeq.CompareAndSwap(cur, seq) {
			if s.unackedC2S.Add(1) >= ackBatchThreshold {
				s.needsAck.Store(true)
				return true
			}
			return false
		}
	}
}

func (s *Session) takeAckState() uint32 {
	s.needsAck.Store(false)
	s.unackedC2S.Store(0)
	return s.c2sLastSeq.Load()
}

func (s *Session) consumeNeedsAck() (uint32, bool) {
	if !s.needsAck.Swap(false) {
		return s.c2sLastSeq.Load(), false
	}
	s.unackedC2S.Store(0)
	return s.c2sLastSeq.Load(), true
}

func (s *Session) writeAckInto(ws *websocket.Conn, dst []byte, ack uint32) error {
	n, err := protocol.EncodeTo(dst, protocol.Frame{
		Type: protocol.TypeAck,
		Ack:  ack,
	})
	if err != nil {
		return err
	}
	return ws.WriteMessage(websocket.BinaryMessage, dst[:n])
}

func (s *Session) sendCloseBestEffort(ws *websocket.Conn, reason byte, msg string) {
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

func (s *Session) signalWriter() {
	select {
	case s.writeWake <- struct{}{}:
	default:
	}
}

func (s *Session) detachGraceDuration() time.Duration {
	grace := time.Duration(s.cfg.ResumeGraceSeconds) * time.Second
	if !s.hasClientTraffic.Load() && grace > unverifiedGraceMax {
		return unverifiedGraceMax
	}
	return grace
}

func nextSeq(cur uint32) uint32 {
	if cur == math.MaxUint32 {
		return 1
	}
	return cur + 1
}

func clampDuration(d, minD, maxD time.Duration) time.Duration {
	if d < minD {
		return minD
	}
	if d > maxD {
		return maxD
	}
	return d
}

func shortID(id string) string {
	if len(id) <= 8 {
		return id
	}
	return id[:8]
}
