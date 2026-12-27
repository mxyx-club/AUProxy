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
/// Bounded thread-safe replay buffer for outbound sequenced UDP datagrams.
/// </summary>
public sealed class ReplayBuffer
{
    private readonly object _lock = new();
    private readonly int _maxFrames;
    private readonly int _maxBytes;
    private readonly List<ReplayItem> _items;
    private uint _nextSeq = 1;
    private int _curBytes;
    private long _evictedCount;

    public ReplayBuffer(int maxFrames = 512, int maxBytes = 512 * 1024)
    {
        _maxFrames = maxFrames > 0 ? maxFrames : 512;
        _maxBytes = maxBytes > 0 ? maxBytes : 512 * 1024;
        _items = new List<ReplayItem>(Math.Min(_maxFrames, 64));
    }

    public int Count
    {
        get { lock (_lock) return _items.Count; }
    }

    public long EvictedCount
    {
        get { lock (_lock) return _evictedCount; }
    }

    public uint LastAssignedSeq
    {
        get { lock (_lock) return _nextSeq == 1 ? 0 : _nextSeq - 1; }
    }

    public uint Push(ReadOnlySpan<byte> payload)
    {
        var copy = payload.ToArray();
        lock (_lock)
        {
            var seq = _nextSeq++;
            if (_nextSeq == 0)
                _nextSeq = 1;

            _items.Add(new ReplayItem(seq, copy));
            _curBytes += copy.Length;

            while (_items.Count > 1 && (_items.Count > _maxFrames || _curBytes > _maxBytes))
            {
                _curBytes -= _items[0].Payload.Length;
                _items.RemoveAt(0);
                _evictedCount++;
            }

            return seq;
        }
    }

    public int Acknowledge(uint ackSeq)
    {
        lock (_lock)
        {
            var cut = 0;
            while (cut < _items.Count && _items[cut].Seq <= ackSeq)
            {
                _curBytes -= _items[cut].Payload.Length;
                cut++;
            }
            if (cut > 0)
                _items.RemoveRange(0, cut);
            return cut;
        }
    }

    public List<ReplayItem> GetFramesAfter(uint lastAck)
    {
        lock (_lock)
        {
            var start = 0;
            while (start < _items.Count && _items[start].Seq <= lastAck)
                start++;

            if (start >= _items.Count)
                return new List<ReplayItem>(0);

            var result = new List<ReplayItem>(_items.Count - start);
            for (var i = start; i < _items.Count; i++)
                result.Add(_items[i]);
            return result;
        }
    }

    public void Clear()
    {
        lock (_lock)
        {
            _items.Clear();
            _curBytes = 0;
            _nextSeq = 1;
        }
    }
}

/// <summary>
/// Bounded FIFO queue for Hazel 0x00 unreliable datagrams.
/// Evicts oldest items when full so the newest movement/state is preserved.
/// </summary>
public sealed class DroppableUnreliableQueue
{
    private readonly object _lock = new();
    private readonly int _maxSize;
    private readonly Queue<byte[]> _queue;
    private long _droppedCount;

    public DroppableUnreliableQueue(int maxSize = 16)
    {
        _maxSize = maxSize > 0 ? maxSize : 16;
        _queue = new Queue<byte[]>(_maxSize);
    }

    public int Count
    {
        get { lock (_lock) return _queue.Count; }
    }

    public long DroppedCount
    {
        get { lock (_lock) return _droppedCount; }
    }

    public bool Enqueue(ReadOnlySpan<byte> payload)
    {
        var copy = payload.ToArray();
        lock (_lock)
        {
            var evicted = false;
            if (_queue.Count >= _maxSize)
            {
                _queue.Dequeue();
                _droppedCount++;
                evicted = true;
            }
            _queue.Enqueue(copy);
            return evicted;
        }
    }

    public bool TryDequeue(out byte[]? payload)
    {
        lock (_lock)
        {
            if (_queue.Count == 0)
            {
                payload = null;
                return false;
            }
            payload = _queue.Dequeue();
            return true;
        }
    }

    public int Clear()
    {
        lock (_lock)
        {
            var n = _queue.Count;
            if (n == 0) return 0;
            _queue.Clear();
            _droppedCount += n;
            return n;
        }
    }
}
