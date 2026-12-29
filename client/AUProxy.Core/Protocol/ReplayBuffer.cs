using System.Buffers;

namespace AUProxy.Core.Protocol;

public readonly struct ReplayItem
{
    public uint Seq { get; }
    public byte[] Payload { get; }

    public ReplayItem(uint seq, byte[] payload)
    {
        Seq = seq;
        Payload = payload;
    }
}

/// <summary>
/// Bounded thread-safe circular ring buffer for outbound sequenced UDP datagrams.
/// Payloads are immutable owned byte[] arrays so readers may safely iterate snapshots
/// while Acknowledge concurrently advances the ring head.
/// </summary>
public sealed class ReplayBuffer
{
    private readonly object _lock = new();
    private readonly int _maxFrames;
    private readonly int _maxBytes;
    private readonly ReplayItem[] _ring;
    private readonly long[] _pushedAtTicks;
    private int _head;
    private int _count;
    private uint _nextSeq = 1;
    private int _curBytes;
    private long _evictedCount;
    private uint _maxEvictedSeq;

    internal Func<long> TickCount64Provider { get; set; } = static () => Environment.TickCount64;

    public ReplayBuffer(int maxFrames = 1024, int maxBytes = 512 * 1024)
    {
        _maxFrames = maxFrames > 0 ? maxFrames : 1024;
        _maxBytes = maxBytes > 0 ? maxBytes : 512 * 1024;
        _ring = new ReplayItem[_maxFrames];
        _pushedAtTicks = new long[_maxFrames];
    }

    public int Count
    {
        get { lock (_lock) return _count; }
    }

    public long EvictedCount
    {
        get { lock (_lock) return _evictedCount; }
    }

    public uint LastAssignedSeq
    {
        get { lock (_lock) return _nextSeq == 1 ? 0 : _nextSeq - 1; }
    }

    public uint MaxEvictedSeq
    {
        get { lock (_lock) return _maxEvictedSeq; }
    }

    public bool HasEvictedAfter(uint seq)
    {
        lock (_lock) return _maxEvictedSeq > seq;
    }

    public uint Push(ReadOnlySpan<byte> payload)
    {
        var copy = payload.ToArray();
        var now = TickCount64Provider();
        lock (_lock)
        {
            var seq = _nextSeq++;
            if (_nextSeq == 0)
                _nextSeq = 1;

            if (_count >= _maxFrames)
            {
                EvictHeadLocked();
            }

            var tail = (_head + _count) % _ring.Length;
            _ring[tail] = new ReplayItem(seq, copy);
            _pushedAtTicks[tail] = now;
            _count++;
            _curBytes += copy.Length;

            while (_count > 1 && _curBytes > _maxBytes)
            {
                EvictHeadLocked();
            }

            return seq;
        }
    }

    /// <summary>
    /// Returns true when unacknowledged reliable frames indicate sustained congestion:
    /// count or total bytes meets threshold AND the oldest unacknowledged frame has waited at least minAgeMs.
    /// </summary>
    public bool IsCongested(int minFrames, int minBytes, long minAgeMs)
    {
        var now = TickCount64Provider();
        lock (_lock)
        {
            if (_count == 0)
                return false;
            if (_count < minFrames && _curBytes < minBytes)
                return false;
            return now - _pushedAtTicks[_head] >= minAgeMs;
        }
    }

    public int Acknowledge(uint ackSeq)
    {
        lock (_lock)
            return AcknowledgeLocked(ackSeq);
    }

    /// <summary>
    /// Atomically checks whether any frame with Seq &gt; ackSeq has been evicted.
    /// Returns false (leaving the buffer untouched) if an unacknowledged gap exists;
    /// otherwise prunes frames with Seq &lt;= ackSeq and returns true.
    /// </summary>
    public bool TryAcknowledge(uint ackSeq, out uint maxEvictedSeq)
    {
        lock (_lock)
        {
            if (_maxEvictedSeq > ackSeq)
            {
                maxEvictedSeq = _maxEvictedSeq;
                return false;
            }
            AcknowledgeLocked(ackSeq);
            maxEvictedSeq = _maxEvictedSeq;
            return true;
        }
    }

    private int AcknowledgeLocked(uint ackSeq)
    {
        var cut = 0;
        while (_count > 0 && _ring[_head].Seq <= ackSeq)
        {
            _curBytes -= _ring[_head].Payload.Length;
            _ring[_head] = default;
            _pushedAtTicks[_head] = 0;
            _head = (_head + 1) % _ring.Length;
            _count--;
            cut++;
        }
        return cut;
    }

    public int GetFramesAfter(uint lastAck, List<ReplayItem> destination)
    {
        destination.Clear();
        lock (_lock)
            return GetFramesAfterLocked(lastAck, destination);
    }

    /// <summary>
    /// Atomically checks for unacknowledged eviction beyond cursor and snapshots
    /// all buffered frames with Seq &gt; cursor into destination.
    /// </summary>
    public bool TryGetFramesAfter(uint cursor, List<ReplayItem> destination, out int count, out uint maxEvictedSeq)
    {
        destination.Clear();
        lock (_lock)
        {
            if (_maxEvictedSeq > cursor)
            {
                count = 0;
                maxEvictedSeq = _maxEvictedSeq;
                return false;
            }
            count = GetFramesAfterLocked(cursor, destination);
            maxEvictedSeq = _maxEvictedSeq;
            return true;
        }
    }

    private int GetFramesAfterLocked(uint lastAck, List<ReplayItem> destination)
    {
        if (_count == 0)
            return 0;

        var newestIdx = (_head + _count - 1) % _ring.Length;
        var newestSeq = _ring[newestIdx].Seq;
        if (newestSeq <= lastAck)
            return 0;

        var headSeq = _ring[_head].Seq;
        int start;
        if (headSeq > lastAck)
        {
            start = 0;
        }
        else if (headSeq <= newestSeq)
        {
            var diff = (long)(lastAck - headSeq) + 1;
            if (diff >= 0 && diff < _count &&
                _ring[(_head + (int)diff) % _ring.Length].Seq > lastAck &&
                (diff == 0 || _ring[(_head + (int)diff - 1) % _ring.Length].Seq <= lastAck))
            {
                start = (int)diff;
            }
            else
            {
                start = LinearSearchStartLocked(lastAck);
            }
        }
        else
        {
            start = LinearSearchStartLocked(lastAck);
        }

        var added = _count - start;
        if (added <= 0)
            return 0;

        var idx = (_head + start) % _ring.Length;
        for (var i = 0; i < added; i++)
        {
            destination.Add(_ring[idx]);
            idx++;
            if (idx == _ring.Length)
                idx = 0;
        }
        return added;
    }

    public List<ReplayItem> GetFramesAfter(uint lastAck)
    {
        var result = new List<ReplayItem>();
        GetFramesAfter(lastAck, result);
        return result;
    }

    public void Clear()
    {
        lock (_lock)
        {
            var idx = _head;
            for (var i = 0; i < _count; i++)
            {
                _ring[idx] = default;
                _pushedAtTicks[idx] = 0;
                idx++;
                if (idx == _ring.Length)
                    idx = 0;
            }
            _head = 0;
            _count = 0;
            _curBytes = 0;
            _nextSeq = 1;
            _maxEvictedSeq = 0;
        }
    }

    private void EvictHeadLocked()
    {
        var evictedSeq = _ring[_head].Seq;
        if (evictedSeq > _maxEvictedSeq)
            _maxEvictedSeq = evictedSeq;
        _curBytes -= _ring[_head].Payload.Length;
        _ring[_head] = default;
        _pushedAtTicks[_head] = 0;
        _head = (_head + 1) % _ring.Length;
        _count--;
        _evictedCount++;
    }

    private int LinearSearchStartLocked(uint lastAck)
    {
        var idx = _head;
        for (var i = 0; i < _count; i++)
        {
            if (_ring[idx].Seq > lastAck)
                return i;
            idx++;
            if (idx == _ring.Length)
                idx = 0;
        }
        return _count;
    }
}

/// <summary>
/// Bounded FIFO circular ring queue for Hazel 0x00 unreliable datagrams.
/// Evicts oldest items when full so the newest movement/state is preserved.
/// Supports pooled buffers for zero-allocation hot-path forwarding.
/// </summary>
public sealed class DroppableUnreliableQueue
{
    private readonly record struct QueueSlot(byte[] Buffer, int Length, bool Pooled, long EnqueuedAtTicks);

    private readonly object _lock = new();
    private readonly int _maxSize;
    private readonly QueueSlot[] _ring;
    private int _head;
    private int _count;
    private long _droppedCount;

    internal Func<long> TickCount64Provider { get; set; } = static () => Environment.TickCount64;

    public DroppableUnreliableQueue(int maxSize = 16)
    {
        _maxSize = maxSize > 0 ? maxSize : 16;
        _ring = new QueueSlot[_maxSize];
    }

    public int Count
    {
        get { lock (_lock) return _count; }
    }

    public long DroppedCount
    {
        get { lock (_lock) return _droppedCount; }
    }

    public bool Enqueue(ReadOnlySpan<byte> payload)
    {
        var copy = payload.ToArray();
        var now = TickCount64Provider();
        QueueSlot evictedSlot = default;
        var evicted = false;

        lock (_lock)
        {
            if (_count >= _maxSize)
            {
                evictedSlot = _ring[_head];
                _ring[_head] = default;
                _head = (_head + 1) % _ring.Length;
                _count--;
                _droppedCount++;
                evicted = true;
            }

            var tail = (_head + _count) % _ring.Length;
            _ring[tail] = new QueueSlot(copy, copy.Length, Pooled: false, EnqueuedAtTicks: now);
            _count++;
        }

        if (evicted && evictedSlot.Pooled)
            ArrayPool<byte>.Shared.Return(evictedSlot.Buffer);

        return evicted;
    }

    public bool EnqueuePooled(ReadOnlySpan<byte> payload)
    {
        var buf = ArrayPool<byte>.Shared.Rent(payload.Length);
        payload.CopyTo(buf);
        var now = TickCount64Provider();

        QueueSlot evictedSlot = default;
        var evicted = false;

        lock (_lock)
        {
            if (_count >= _maxSize)
            {
                evictedSlot = _ring[_head];
                _ring[_head] = default;
                _head = (_head + 1) % _ring.Length;
                _count--;
                _droppedCount++;
                evicted = true;
            }

            var tail = (_head + _count) % _ring.Length;
            _ring[tail] = new QueueSlot(buf, payload.Length, Pooled: true, EnqueuedAtTicks: now);
            _count++;
        }

        if (evicted && evictedSlot.Pooled)
            ArrayPool<byte>.Shared.Return(evictedSlot.Buffer);

        return evicted;
    }

    public bool TryDequeue(out byte[]? payload)
    {
        QueueSlot slot;
        lock (_lock)
        {
            if (_count == 0)
            {
                payload = null;
                return false;
            }
            slot = _ring[_head];
            _ring[_head] = default;
            _head = (_head + 1) % _ring.Length;
            _count--;
        }

        if (!slot.Pooled)
        {
            payload = slot.Buffer;
            return true;
        }

        var copy = new byte[slot.Length];
        Buffer.BlockCopy(slot.Buffer, 0, copy, 0, slot.Length);
        ArrayPool<byte>.Shared.Return(slot.Buffer);
        payload = copy;
        return true;
    }

    public bool TryDequeuePooled(out byte[]? buffer, out int length, out bool pooled)
        => TryDequeuePooledFresh(0, out buffer, out length, out pooled, out _);

    /// <summary>
    /// Dequeues the oldest entry whose age does not exceed maxAgeMs (when maxAgeMs &gt; 0),
    /// discarding and returning any expired pooled buffers ahead of it.
    /// </summary>
    public bool TryDequeuePooledFresh(long maxAgeMs, out byte[]? buffer, out int length, out bool pooled, out int expiredDropped)
    {
        expiredDropped = 0;
        List<byte[]>? expiredPooled = null;
        QueueSlot freshSlot = default;
        var found = false;
        var now = maxAgeMs > 0 ? TickCount64Provider() : 0;

        lock (_lock)
        {
            while (_count > 0)
            {
                var slot = _ring[_head];
                _ring[_head] = default;
                _head = (_head + 1) % _ring.Length;
                _count--;

                if (maxAgeMs > 0 && now - slot.EnqueuedAtTicks > maxAgeMs)
                {
                    _droppedCount++;
                    expiredDropped++;
                    if (slot.Pooled)
                    {
                        expiredPooled ??= new List<byte[]>(4);
                        expiredPooled.Add(slot.Buffer);
                    }
                    continue;
                }

                freshSlot = slot;
                found = true;
                break;
            }
        }

        if (expiredPooled != null)
        {
            foreach (var buf in expiredPooled)
                ArrayPool<byte>.Shared.Return(buf);
        }

        if (!found)
        {
            buffer = null;
            length = 0;
            pooled = false;
            return false;
        }

        buffer = freshSlot.Buffer;
        length = freshSlot.Length;
        pooled = freshSlot.Pooled;
        return true;
    }

    public int Clear()
    {
        int n;
        List<byte[]>? pooledToReturn = null;

        lock (_lock)
        {
            n = _count;
            if (n == 0)
                return 0;

            var idx = _head;
            for (var i = 0; i < _count; i++)
            {
                var slot = _ring[idx];
                if (slot.Pooled)
                {
                    pooledToReturn ??= new List<byte[]>(_count);
                    pooledToReturn.Add(slot.Buffer);
                }
                _ring[idx] = default;
                idx++;
                if (idx == _ring.Length)
                    idx = 0;
            }
            _head = 0;
            _count = 0;
            _droppedCount += n;
        }

        if (pooledToReturn != null)
        {
            foreach (var buf in pooledToReturn)
                ArrayPool<byte>.Shared.Return(buf);
        }

        return n;
    }
}
