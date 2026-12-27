package session

import (
	"bytes"
	"testing"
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
