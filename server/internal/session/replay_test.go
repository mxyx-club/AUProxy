package session

import (
	"bytes"
	"testing"
	"time"
)

func TestReplayBufferPushAckReplayAndBounds(t *testing.T) {
	buf := NewReplayBuffer(3, 100)

	s1 := buf.Push([]byte{1, 1})
	s2 := buf.Push([]byte{1, 2})
	s3 := buf.Push([]byte{1, 3})
	if s1 != 1 || s2 != 2 || s3 != 3 {
		t.Fatalf("unexpected seqs: %d %d %d", s1, s2, s3)
	}

	// Pushing 4th evicts seq 1 (maxFrames = 3)
	s4 := buf.Push([]byte{1, 4})
	if s4 != 4 || buf.Len() != 3 || buf.Evicted() != 1 {
		t.Fatalf("expected len=3 evicted=1, got len=%d evicted=%d", buf.Len(), buf.Evicted())
	}

	items := buf.ReplayAfter(1)
	if len(items) != 3 || items[0].Seq != 2 || items[2].Seq != 4 {
		t.Fatalf("unexpected replay items: %+v", items)
	}

	acked := buf.Ack(3)
	if acked != 2 || buf.Len() != 1 {
		t.Fatalf("expected acked=2 len=1, got acked=%d len=%d", acked, buf.Len())
	}
	rem := buf.ReplayAfter(0)
	if len(rem) != 1 || rem[0].Seq != 4 || !bytes.Equal(rem[0].Payload, []byte{1, 4}) {
		t.Fatalf("unexpected remaining: %+v", rem)
	}
}

func TestReplayBufferByteBound(t *testing.T) {
	buf := NewReplayBuffer(100, 10)
	buf.Push([]byte{1, 2, 3, 4})
	buf.Push([]byte{5, 6, 7, 8})
	// Total 8 bytes <= 10. Push 4 more -> total 12 -> evicts first item (8 bytes remaining).
	buf.Push([]byte{9, 10, 11, 12})

	if buf.Len() != 2 || buf.Evicted() != 1 {
		t.Fatalf("expected len=2 evicted=1, got len=%d evicted=%d", buf.Len(), buf.Evicted())
	}
	items := buf.ReplayAfter(0)
	if items[0].Seq != 2 || items[1].Seq != 3 {
		t.Fatalf("unexpected seqs after byte eviction: %+v", items)
	}
}

func TestUnreliableQueueDropsOldest(t *testing.T) {
	q := NewUnreliableQueue(3)
	q.Enqueue([]byte{0x00, 1})
	q.Enqueue([]byte{0x00, 2})
	q.Enqueue([]byte{0x00, 3})
	if evicted := q.Enqueue([]byte{0x00, 4}); !evicted {
		t.Fatal("expected eviction on 4th enqueue")
	}
	if evicted := q.Enqueue([]byte{0x00, 5}); !evicted {
		t.Fatal("expected eviction on 5th enqueue")
	}
	if q.Dropped() != 2 || q.Len() != 3 {
		t.Fatalf("expected dropped=2 len=3, got dropped=%d len=%d", q.Dropped(), q.Len())
	}

	got := make([]byte, 0, 3)
	for {
		p, ok := q.TryDequeue()
		if !ok {
			break
		}
		got = append(got, p[1])
	}
	if !bytes.Equal(got, []byte{3, 4, 5}) {
		t.Fatalf("expected newest [3 4 5], got %v", got)
	}
}

func TestUnreliableQueueClear(t *testing.T) {
	q := NewUnreliableQueue(5)
	q.Enqueue([]byte{0x00, 1})
	q.Enqueue([]byte{0x00, 2})
	n := q.Clear()
	if n != 2 || q.Len() != 0 || q.Dropped() != 2 {
		t.Fatalf("unexpected clear state: n=%d len=%d dropped=%d", n, q.Len(), q.Dropped())
	}
}

func TestReplayBufferRingWraparoundAndReuse(t *testing.T) {
	buf := NewReplayBuffer(4, 1024)
	reusable := make([]ReplayItem, 0, 8)

	for i := 1; i <= 50; i++ {
		seq := buf.Push([]byte{0x01, byte(i)})
		if seq != uint32(i) {
			t.Fatalf("expected seq %d, got %d", i, seq)
		}
		if i > 2 {
			buf.Ack(uint32(i - 2))
		}
		reusable = buf.ReplayAfterInto(uint32(i-1), reusable)
		if len(reusable) != 1 || reusable[0].Seq != uint32(i) || reusable[0].Payload[1] != byte(i) {
			t.Fatalf("iteration %d unexpected replay: %+v", i, reusable)
		}
	}

	// Ensure up-to-date ack returns empty slice reusing capacity.
	reusable = buf.ReplayAfterInto(50, reusable)
	if len(reusable) != 0 {
		t.Fatalf("expected empty replay for ack=50, got %d", len(reusable))
	}
}

func TestUnreliableQueueRingWraparoundWithPoolRelease(t *testing.T) {
	q := NewUnreliableQueue(4)
	for i := 0; i < 120; i++ {
		payload := []byte{0x00, byte(i), byte(i >> 1)}
		q.Enqueue(payload)
		if i%3 == 0 {
			got, ok := q.TryDequeue()
			if !ok {
				t.Fatalf("expected item at iteration %d", i)
			}
			if len(got) != 3 || got[0] != 0x00 {
				t.Fatalf("corrupted pooled payload: %v", got)
			}
			ReleaseUnreliableBuffer(got)
		}
	}

	// Drain remaining and verify monotonic newest entries.
	var prev byte
	first := true
	count := 0
	for {
		got, ok := q.TryDequeue()
		if !ok {
			break
		}
		if !first && got[1] <= prev {
			t.Fatalf("expected strictly increasing items, got prev=%d curr=%d", prev, got[1])
		}
		prev = got[1]
		first = false
		count++
		ReleaseUnreliableBuffer(got)
	}
	if count != 4 {
		t.Fatalf("expected 4 remaining items after overflow, got %d", count)
	}
	if q.Len() != 0 {
		t.Fatalf("expected empty queue, got %d", q.Len())
	}
}

func TestReplayBufferHasEvictedAfter(t *testing.T) {
	buf := NewReplayBuffer(2, 1024)
	buf.Push([]byte{0x01, 1})
	buf.Push([]byte{0x01, 2})
	if buf.HasEvictedAfter(0) || buf.MaxEvictedSeq() != 0 {
		t.Fatal("expected no eviction yet")
	}
	buf.Push([]byte{0x01, 3}) // evicts seq 1
	if buf.MaxEvictedSeq() != 1 {
		t.Fatalf("expected maxEvictedSeq=1, got %d", buf.MaxEvictedSeq())
	}
	if !buf.HasEvictedAfter(0) {
		t.Fatal("expected HasEvictedAfter(0) to be true")
	}
	if buf.HasEvictedAfter(1) {
		t.Fatal("expected HasEvictedAfter(1) to be false")
	}
}

func TestReplayBufferAckCheckedAndReplayAfterCheckedInto(t *testing.T) {
	buf := NewReplayBuffer(2, 1024)
	buf.Push([]byte{0x01, 1})
	buf.Push([]byte{0x01, 2})

	// No eviction yet: AckChecked prunes seq=1 and ReplayAfterCheckedInto returns seq=2 with gap=false.
	evicted, maxEvicted := buf.AckChecked(1)
	if evicted || maxEvicted != 0 || buf.Len() != 1 {
		t.Fatalf("unexpected AckChecked before eviction: evicted=%v maxEvicted=%d len=%d", evicted, maxEvicted, buf.Len())
	}

	items, gap, maxEvicted := buf.ReplayAfterCheckedInto(1, nil)
	if gap || maxEvicted != 0 || len(items) != 1 || items[0].Seq != 2 {
		t.Fatalf("unexpected ReplayAfterCheckedInto before eviction: gap=%v maxEvicted=%d items=%+v", gap, maxEvicted, items)
	}

	// Push seq=3 (ok, len=2) and seq=4 (evicts seq=2 -> maxEvictedSeq=2).
	buf.Push([]byte{0x01, 3})
	buf.Push([]byte{0x01, 4})

	evicted, maxEvicted = buf.AckChecked(1)
	if !evicted || maxEvicted != 2 || buf.Len() != 2 {
		t.Fatalf("expected AckChecked(1) to report eviction without pruning: evicted=%v maxEvicted=%d len=%d", evicted, maxEvicted, buf.Len())
	}

	items, gap, maxEvicted = buf.ReplayAfterCheckedInto(1, items)
	if !gap || maxEvicted != 2 || len(items) != 0 {
		t.Fatalf("expected ReplayAfterCheckedInto(1) gap=true maxEvicted=2, got gap=%v maxEvicted=%d len=%d", gap, maxEvicted, len(items))
	}

	// Cursor at maxEvictedSeq (2) is contiguous again.
	items, gap, maxEvicted = buf.ReplayAfterCheckedInto(2, items)
	if gap || maxEvicted != 2 || len(items) != 2 || items[0].Seq != 3 || items[1].Seq != 4 {
		t.Fatalf("unexpected ReplayAfterCheckedInto(2): gap=%v maxEvicted=%d items=%+v", gap, maxEvicted, items)
	}
}

func TestReplayBufferPushWithStatsAndIsCongested(t *testing.T) {
	buf := NewReplayBuffer(3, 1024)
	seq, evicted, maxEv := buf.PushWithStats([]byte{0x01, 1})
	if seq != 1 || evicted != 0 || maxEv != 0 {
		t.Fatalf("unexpected PushWithStats #1: seq=%d evicted=%d maxEv=%d", seq, evicted, maxEv)
	}
	buf.PushWithStats([]byte{0x01, 2})
	buf.PushWithStats([]byte{0x01, 3})
	seq, evicted, maxEv = buf.PushWithStats([]byte{0x01, 4})
	if seq != 4 || evicted != 1 || maxEv != 1 {
		t.Fatalf("unexpected PushWithStats #4: seq=%d evicted=%d maxEv=%d", seq, evicted, maxEv)
	}

	// Not congested when age threshold hasn't elapsed.
	if buf.IsCongested(2, 1024, time.Hour) {
		t.Fatal("expected IsCongested=false when age < minAge")
	}
	// Backdate oldest item to test age + count/bytes threshold deterministically.
	buf.mu.Lock()
	buf.ring[buf.head].pushedAt = time.Now().Add(-500 * time.Millisecond)
	buf.mu.Unlock()

	if buf.IsCongested(10, 1024, 250*time.Millisecond) {
		t.Fatal("expected IsCongested=false when neither count nor bytes meets threshold")
	}
	if !buf.IsCongested(3, 1024, 250*time.Millisecond) {
		t.Fatal("expected IsCongested=true when frame count and age meet threshold")
	}
	if !buf.IsCongested(100, 4, 250*time.Millisecond) {
		t.Fatal("expected IsCongested=true when byte count and age meet threshold")
	}
}

func TestUnreliableQueueTryDequeueFreshDropsExpired(t *testing.T) {
	q := NewUnreliableQueue(4)
	q.Enqueue([]byte{0x00, 1})
	q.Enqueue([]byte{0x00, 2})
	q.Enqueue([]byte{0x00, 3})

	// Backdate the first two packets beyond the 200ms TTL.
	q.mu.Lock()
	q.ring[0].enqueuedAt = time.Now().Add(-500 * time.Millisecond)
	q.ring[1].enqueuedAt = time.Now().Add(-300 * time.Millisecond)
	q.mu.Unlock()

	got, expired, ok := q.TryDequeueFresh(200 * time.Millisecond)
	if !ok || expired != 2 || len(got) != 2 || got[1] != 3 {
		t.Fatalf("expected fresh item [0 3] with expired=2, got ok=%v expired=%d data=%v", ok, expired, got)
	}
	ReleaseUnreliableBuffer(got)
	if q.Dropped() != 2 || q.Len() != 0 {
		t.Fatalf("expected dropped=2 len=0, got dropped=%d len=%d", q.Dropped(), q.Len())
	}
}
