package session

import (
	"sync"
)

// ReplayItem stores a sequenced UDP datagram awaiting peer acknowledgment.
type ReplayItem struct {
	Seq     uint32
	Payload []byte
}

// ReplayBuffer stores outbound sequenced frames in monotonic order and enforces
// both frame count and total byte bounds.
type ReplayBuffer struct {
	mu        sync.Mutex
	maxFrames int
	maxBytes  int
	nextSeq   uint32
	curBytes  int
	evicted   uint64
	items     []ReplayItem
}

// NewReplayBuffer constructs a bounded replay buffer starting sequence numbers at 1.
func NewReplayBuffer(maxFrames, maxBytes int) *ReplayBuffer {
	if maxFrames <= 0 {
		maxFrames = 512
	}
	if maxBytes <= 0 {
		maxBytes = 512 * 1024
	}
	return &ReplayBuffer{
		maxFrames: maxFrames,
		maxBytes:  maxBytes,
		nextSeq:   1,
		items:     make([]ReplayItem, 0, minInt(maxFrames, 64)),
	}
}

// Push copies payload, assigns the next monotonic sequence number, and evicts
// oldest entries if frame count or byte bounds are exceeded.
func (b *ReplayBuffer) Push(payload []byte) uint32 {
	cp := make([]byte, len(payload))
	copy(cp, payload)

	b.mu.Lock()
	defer b.mu.Unlock()

	seq := b.nextSeq
	b.nextSeq++
	if b.nextSeq == 0 {
		// Wrap defensively to avoid seq == 0 (invalid per wire protocol).
		b.nextSeq = 1
	}

	b.items = append(b.items, ReplayItem{Seq: seq, Payload: cp})
	b.curBytes += len(cp)

	for len(b.items) > 1 && (len(b.items) > b.maxFrames || b.curBytes > b.maxBytes) {
		b.curBytes -= len(b.items[0].Payload)
		b.items[0].Payload = nil
		b.items = b.items[1:]
		b.evicted++
	}
	b.compactLocked()
	return seq
}

// Ack discards all buffered frames with Seq <= ackSeq.
func (b *ReplayBuffer) Ack(ackSeq uint32) int {
	b.mu.Lock()
	defer b.mu.Unlock()

	cut := 0
	for cut < len(b.items) && b.items[cut].Seq <= ackSeq {
		b.curBytes -= len(b.items[cut].Payload)
		b.items[cut].Payload = nil
		cut++
	}
	if cut > 0 {
		b.items = b.items[cut:]
		b.compactLocked()
	}
	return cut
}

// ReplayAfter returns copies of all buffered frames with Seq > lastAck in order.
func (b *ReplayBuffer) ReplayAfter(lastAck uint32) []ReplayItem {
	b.mu.Lock()
	defer b.mu.Unlock()

	start := 0
	for start < len(b.items) && b.items[start].Seq <= lastAck {
		start++
	}
	if start >= len(b.items) {
		return nil
	}
	out := make([]ReplayItem, len(b.items)-start)
	for i := start; i < len(b.items); i++ {
		out[i-start] = ReplayItem{
			Seq:     b.items[i].Seq,
			Payload: b.items[i].Payload, // immutable once pushed
		}
	}
	return out
}

// Len returns the number of currently buffered frames.
func (b *ReplayBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.items)
}

// Evicted returns total frames dropped due to buffer capacity bounds.
func (b *ReplayBuffer) Evicted() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.evicted
}

// LastAssignedSeq returns the highest sequence number assigned so far (0 if empty).
func (b *ReplayBuffer) LastAssignedSeq() uint32 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.nextSeq == 1 {
		return 0
	}
	return b.nextSeq - 1
}

func (b *ReplayBuffer) compactLocked() {
	if len(b.items) == 0 && cap(b.items) > 128 {
		b.items = make([]ReplayItem, 0, minInt(b.maxFrames, 64))
		return
	}
	if cap(b.items) > 128 && len(b.items)*4 < cap(b.items) {
		shrunk := make([]ReplayItem, len(b.items), maxInt(len(b.items)*2, 64))
		copy(shrunk, b.items)
		b.items = shrunk
	}
}

// UnreliableQueue is a bounded FIFO queue for Hazel 0x00 unreliable datagrams.
// When full, it evicts the oldest datagram to preserve the newest game state.
type UnreliableQueue struct {
	mu      sync.Mutex
	maxSize int
	items   [][]byte
	dropped uint64
}

// NewUnreliableQueue constructs a bounded queue that drops oldest entries on overflow.
func NewUnreliableQueue(maxSize int) *UnreliableQueue {
	if maxSize <= 0 {
		maxSize = 16
	}
	return &UnreliableQueue{
		maxSize: maxSize,
		items:   make([][]byte, 0, maxSize),
	}
}

// Enqueue appends a copy of payload, evicting the oldest entry if the queue is full.
// Returns true if an older packet was evicted.
func (q *UnreliableQueue) Enqueue(payload []byte) bool {
	cp := make([]byte, len(payload))
	copy(cp, payload)

	q.mu.Lock()
	defer q.mu.Unlock()

	evicted := false
	if len(q.items) >= q.maxSize {
		q.items[0] = nil
		q.items = q.items[1:]
		q.dropped++
		evicted = true
	}
	q.items = append(q.items, cp)
	return evicted
}

// TryDequeue pops the oldest queued datagram if available.
func (q *UnreliableQueue) TryDequeue() ([]byte, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) == 0 {
		return nil, false
	}
	item := q.items[0]
	q.items[0] = nil
	q.items = q.items[1:]
	if len(q.items) == 0 {
		q.items = q.items[:0]
	}
	return item, true
}

// Clear drops all queued unreliable packets and counts them as dropped.
func (q *UnreliableQueue) Clear() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	n := len(q.items)
	if n == 0 {
		return 0
	}
	for i := range q.items {
		q.items[i] = nil
	}
	q.items = q.items[:0]
	q.dropped += uint64(n)
	return n
}

// Len returns the number of queued packets.
func (q *UnreliableQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// Dropped returns the cumulative count of dropped unreliable packets.
func (q *UnreliableQueue) Dropped() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
