package session

import (
	"sync"
	"time"

	"github.com/auproxy/server/internal/protocol"
)

// ReplayItem stores a sequenced UDP datagram awaiting peer acknowledgment.
type ReplayItem struct {
	Seq      uint32
	Payload  []byte
	pushedAt time.Time
}

// ReplayBuffer stores outbound sequenced frames in a fixed-capacity circular ring
// in monotonic order and enforces both frame count and total byte bounds.
// Payloads are immutable once pushed so ReplayAfterInto snapshots remain safe
// even while Ack concurrently advances the ring head.
type ReplayBuffer struct {
	mu        sync.Mutex
	maxFrames int
	maxBytes  int
	nextSeq       uint32
	curBytes      int
	evicted       uint64
	maxEvictedSeq uint32
	maxAckedSeq   uint32
	ring          []ReplayItem
	head      int
	count     int
}

// NewReplayBuffer constructs a bounded ring-based replay buffer starting sequence numbers at 1.
func NewReplayBuffer(maxFrames, maxBytes int) *ReplayBuffer {
	if maxFrames <= 0 {
		maxFrames = 1024
	}
	if maxBytes <= 0 {
		maxBytes = 512 * 1024
	}
	return &ReplayBuffer{
		maxFrames: maxFrames,
		maxBytes:  maxBytes,
		nextSeq:   1,
		ring:      make([]ReplayItem, maxFrames),
	}
}

// Push copies payload, assigns the next monotonic sequence number, and evicts
// oldest entries if frame count or byte bounds are exceeded.
func (b *ReplayBuffer) Push(payload []byte) uint32 {
	seq, _, _ := b.PushWithStats(payload)
	return seq
}

// PushWithStats pushes payload and returns the assigned sequence number together
// with the cumulative eviction count and highest evicted sequence under one lock.
func (b *ReplayBuffer) PushWithStats(payload []byte) (seq uint32, evicted uint64, maxEvicted uint32) {
	cp := make([]byte, len(payload))
	copy(cp, payload)
	now := time.Now()

	b.mu.Lock()
	defer b.mu.Unlock()

	seq = b.nextSeq
	b.nextSeq++
	if b.nextSeq == 0 {
		// Defensive guard against seq == 0 (invalid per wire protocol); single-session seqs are 1..2^32-1 (wraparound not supported).
		b.nextSeq = 1
	}

	if b.count >= b.maxFrames {
		b.evictHeadLocked()
	}

	tail := (b.head + b.count) % len(b.ring)
	b.ring[tail] = ReplayItem{Seq: seq, Payload: cp, pushedAt: now}
	b.count++
	b.curBytes += len(cp)

	for b.count > 1 && b.curBytes > b.maxBytes {
		b.evictHeadLocked()
	}
	return seq, b.evicted, b.maxEvictedSeq
}

// IsCongested reports whether unacknowledged reliable frames indicate sustained
// transport congestion (either frame count or byte count meets threshold AND the
// oldest unacknowledged frame has been waiting for at least minAge).
func (b *ReplayBuffer) IsCongested(minFrames, minBytes int, minAge time.Duration) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.count == 0 {
		return false
	}
	if b.count < minFrames && b.curBytes < minBytes {
		return false
	}
	return time.Since(b.ring[b.head].pushedAt) >= minAge
}

// Ack discards all buffered frames with Seq <= ackSeq.
func (b *ReplayBuffer) Ack(ackSeq uint32) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ackLocked(ackSeq)
}

// AckChecked atomically checks whether any frame with Seq > lastAck has been evicted.
// If evicted is true, it leaves the buffer untouched and returns maxEvictedSeq;
// otherwise it prunes frames with Seq <= lastAck and returns evicted=false.
func (b *ReplayBuffer) AckChecked(lastAck uint32) (evicted bool, maxEvicted uint32) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.maxEvictedSeq > lastAck {
		return true, b.maxEvictedSeq
	}
	b.ackLocked(lastAck)
	return false, b.maxEvictedSeq
}

func (b *ReplayBuffer) ackLocked(ackSeq uint32) int {
	effective := ackSeq
	if last := b.lastAssignedLocked(); effective > last {
		effective = last
	}
	if effective > b.maxAckedSeq {
		b.maxAckedSeq = effective
	}

	cut := 0
	for b.count > 0 && b.ring[b.head].Seq <= ackSeq {
		b.curBytes -= len(b.ring[b.head].Payload)
		b.ring[b.head] = ReplayItem{}
		b.head++
		if b.head == len(b.ring) {
			b.head = 0
		}
		b.count--
		cut++
	}
	return cut
}

// MaxAckedSeq returns the highest acknowledged sequence number (clamped to assigned seqs).
func (b *ReplayBuffer) MaxAckedSeq() uint32 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.maxAckedSeq
}

// ReplayAfterInto appends all buffered frames with Seq > lastAck in order to dst[:0],
// reusing dst's backing array when possible.
func (b *ReplayBuffer) ReplayAfterInto(lastAck uint32, dst []ReplayItem) []ReplayItem {
	out := dst[:0]

	b.mu.Lock()
	defer b.mu.Unlock()

	return b.replayAfterLocked(lastAck, out)
}

// ReplayAfterCheckedInto atomically checks for unacknowledged eviction beyond cursor
// and snapshots all buffered frames with Seq > cursor into dst[:0].
func (b *ReplayBuffer) ReplayAfterCheckedInto(cursor uint32, dst []ReplayItem) (out []ReplayItem, gap bool, maxEvicted uint32) {
	out = dst[:0]

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.maxEvictedSeq > cursor {
		return out, true, b.maxEvictedSeq
	}
	return b.replayAfterLocked(cursor, out), false, b.maxEvictedSeq
}

func (b *ReplayBuffer) replayAfterLocked(lastAck uint32, out []ReplayItem) []ReplayItem {
	if b.count == 0 {
		return out
	}

	newestIdx := (b.head + b.count - 1) % len(b.ring)
	newestSeq := b.ring[newestIdx].Seq
	if newestSeq <= lastAck {
		return out
	}

	headSeq := b.ring[b.head].Seq
	start := 0
	if headSeq > lastAck {
		start = 0
	} else if headSeq <= newestSeq {
		diff := uint64(lastAck-headSeq) + 1
		if diff < uint64(b.count) &&
			b.ring[(b.head+int(diff))%len(b.ring)].Seq > lastAck &&
			(diff == 0 || b.ring[(b.head+int(diff)-1)%len(b.ring)].Seq <= lastAck) {
			start = int(diff)
		} else {
			start = b.linearSearchStartLocked(lastAck)
		}
	} else {
		start = b.linearSearchStartLocked(lastAck)
	}

	remaining := b.count - start
	if remaining <= 0 {
		return out
	}

	idx := (b.head + start) % len(b.ring)
	for i := 0; i < remaining; i++ {
		out = append(out, b.ring[idx])
		idx++
		if idx == len(b.ring) {
			idx = 0
		}
	}
	return out
}

// ReplayAfter returns copies of all buffered frames with Seq > lastAck in order.
func (b *ReplayBuffer) ReplayAfter(lastAck uint32) []ReplayItem {
	items := b.ReplayAfterInto(lastAck, nil)
	if len(items) == 0 {
		return nil
	}
	return items
}

// Len returns the number of currently buffered frames.
func (b *ReplayBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.count
}

// Evicted returns total frames dropped due to buffer capacity bounds.
func (b *ReplayBuffer) Evicted() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.evicted
}

// MaxEvictedSeq returns the highest sequence number evicted from the buffer (0 if none).
func (b *ReplayBuffer) MaxEvictedSeq() uint32 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.maxEvictedSeq
}

// HasEvictedAfter reports whether any frame with Seq > lastAck has been evicted.
func (b *ReplayBuffer) HasEvictedAfter(lastAck uint32) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.maxEvictedSeq > lastAck
}

// LastAssignedSeq returns the highest sequence number assigned so far (0 if empty).
func (b *ReplayBuffer) LastAssignedSeq() uint32 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lastAssignedLocked()
}

func (b *ReplayBuffer) lastAssignedLocked() uint32 {
	if b.nextSeq == 1 {
		return 0
	}
	return b.nextSeq - 1
}

func (b *ReplayBuffer) evictHeadLocked() {
	evictedSeq := b.ring[b.head].Seq
	if evictedSeq > b.maxEvictedSeq {
		b.maxEvictedSeq = evictedSeq
	}
	b.curBytes -= len(b.ring[b.head].Payload)
	b.ring[b.head] = ReplayItem{}
	b.head++
	if b.head == len(b.ring) {
		b.head = 0
	}
	b.count--
	b.evicted++
}

func (b *ReplayBuffer) linearSearchStartLocked(lastAck uint32) int {
	idx := b.head
	for i := 0; i < b.count; i++ {
		if b.ring[idx].Seq > lastAck {
			return i
		}
		idx++
		if idx == len(b.ring) {
			idx = 0
		}
	}
	return b.count
}

var unreliableBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, protocol.MaxUdpPayloadSize)
		return &buf
	},
}

func getUnreliableBuf(n int) []byte {
	if n > protocol.MaxUdpPayloadSize {
		return make([]byte, n)
	}
	bp := unreliableBufPool.Get().(*[]byte)
	return (*bp)[:n]
}

// ReleaseUnreliableBuffer returns a buffer previously obtained from UnreliableQueue.TryDequeue
// back to the shared pool once the caller finishes reading it.
func ReleaseUnreliableBuffer(buf []byte) {
	if buf == nil {
		return
	}
	c := cap(buf)
	if c < protocol.MaxUdpPayloadSize || c > protocol.MaxUdpPayloadSize*2 {
		return
	}
	full := buf[:c]
	unreliableBufPool.Put(&full)
}

type unreliableEntry struct {
	payload    []byte
	enqueuedAt time.Time
}

// UnreliableQueue is a fixed-capacity circular FIFO ring queue for Hazel 0x00 unreliable datagrams.
// When full, it evicts the oldest datagram to preserve the newest game state.
type UnreliableQueue struct {
	mu      sync.Mutex
	maxSize int
	ring    []unreliableEntry
	head    int
	count   int
	dropped uint64
}

// NewUnreliableQueue constructs a bounded ring queue that drops oldest entries on overflow.
func NewUnreliableQueue(maxSize int) *UnreliableQueue {
	if maxSize <= 0 {
		maxSize = 16
	}
	return &UnreliableQueue{
		maxSize: maxSize,
		ring:    make([]unreliableEntry, maxSize),
	}
}

// Enqueue appends a pooled copy of payload, evicting the oldest entry if the queue is full.
// Returns true if an older packet was evicted.
func (q *UnreliableQueue) Enqueue(payload []byte) bool {
	cp := getUnreliableBuf(len(payload))
	copy(cp, payload)
	now := time.Now()

	var evictedBuf []byte
	evicted := false

	q.mu.Lock()
	if q.count >= q.maxSize {
		evictedBuf = q.ring[q.head].payload
		q.ring[q.head] = unreliableEntry{}
		q.head++
		if q.head == len(q.ring) {
			q.head = 0
		}
		q.count--
		q.dropped++
		evicted = true
	}

	tail := (q.head + q.count) % len(q.ring)
	q.ring[tail] = unreliableEntry{payload: cp, enqueuedAt: now}
	q.count++
	q.mu.Unlock()

	if evictedBuf != nil {
		ReleaseUnreliableBuffer(evictedBuf)
	}
	return evicted
}

// TryDequeue pops the oldest queued datagram if available.
// Callers may invoke ReleaseUnreliableBuffer once finished with the returned slice.
func (q *UnreliableQueue) TryDequeue() ([]byte, bool) {
	p, _, ok := q.TryDequeueFresh(0)
	return p, ok
}

// TryDequeueFresh pops the oldest queued datagram whose age does not exceed ttl
// (when ttl > 0), discarding and releasing any stale packets ahead of it.
func (q *UnreliableQueue) TryDequeueFresh(ttl time.Duration) (payload []byte, expiredDropped int, ok bool) {
	var expiredBufs [][]byte

	q.mu.Lock()
	now := time.Now()
	for q.count > 0 {
		entry := q.ring[q.head]
		q.ring[q.head] = unreliableEntry{}
		q.head++
		if q.head == len(q.ring) {
			q.head = 0
		}
		q.count--

		if ttl > 0 && now.Sub(entry.enqueuedAt) > ttl {
			expiredBufs = append(expiredBufs, entry.payload)
			q.dropped++
			expiredDropped++
			continue
		}

		q.mu.Unlock()
		for _, buf := range expiredBufs {
			ReleaseUnreliableBuffer(buf)
		}
		return entry.payload, expiredDropped, true
	}
	q.mu.Unlock()

	for _, buf := range expiredBufs {
		ReleaseUnreliableBuffer(buf)
	}
	return nil, expiredDropped, false
}

// Clear drops all queued unreliable packets and counts them as dropped.
func (q *UnreliableQueue) Clear() int {
	q.mu.Lock()
	n := q.count
	if n == 0 {
		q.mu.Unlock()
		return 0
	}

	toRelease := make([][]byte, 0, n)
	idx := q.head
	for i := 0; i < q.count; i++ {
		if q.ring[idx].payload != nil {
			toRelease = append(toRelease, q.ring[idx].payload)
			q.ring[idx] = unreliableEntry{}
		}
		idx++
		if idx == len(q.ring) {
			idx = 0
		}
	}
	q.head = 0
	q.count = 0
	q.dropped += uint64(n)
	q.mu.Unlock()

	for _, buf := range toRelease {
		ReleaseUnreliableBuffer(buf)
	}
	return n
}

// Len returns the number of queued packets.
func (q *UnreliableQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.count
}

// Dropped returns the cumulative count of dropped unreliable packets.
func (q *UnreliableQueue) Dropped() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped
}
