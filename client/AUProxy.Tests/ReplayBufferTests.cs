using System.Buffers;
using AUProxy.Core.Protocol;
using Xunit;

namespace AUProxy.Tests;

public sealed class ReplayBufferTests
{
    [Fact]
    public void ReplayBuffer_PushAckReplayAndFrameBound()
    {
        var buf = new ReplayBuffer(maxFrames: 3, maxBytes: 1024);

        Assert.Equal(1u, buf.Push(new byte[] { 1, 1 }));
        Assert.Equal(2u, buf.Push(new byte[] { 1, 2 }));
        Assert.Equal(3u, buf.Push(new byte[] { 1, 3 }));
        Assert.Equal(4u, buf.Push(new byte[] { 1, 4 }));

        Assert.Equal(3, buf.Count);
        Assert.Equal(1, buf.EvictedCount);

        var replay = buf.GetFramesAfter(1);
        Assert.Equal(3, replay.Count);
        Assert.Equal(new uint[] { 2, 3, 4 }, replay.Select(x => x.Seq).ToArray());

        var acked = buf.Acknowledge(3);
        Assert.Equal(2, acked);
        Assert.Equal(1, buf.Count);
        Assert.Equal(4u, buf.GetFramesAfter(0)[0].Seq);
    }

    [Fact]
    public void ReplayBuffer_EnforcesByteBound()
    {
        var buf = new ReplayBuffer(maxFrames: 100, maxBytes: 10);
        buf.Push(new byte[] { 1, 2, 3, 4 });
        buf.Push(new byte[] { 5, 6, 7, 8 });
        buf.Push(new byte[] { 9, 10, 11, 12 });

        Assert.Equal(2, buf.Count);
        Assert.Equal(1, buf.EvictedCount);
        Assert.Equal(new uint[] { 2, 3 }, buf.GetFramesAfter(0).Select(x => x.Seq).ToArray());
    }

    [Fact]
    public void DroppableUnreliableQueue_EvictsOldestAndKeepsNewest()
    {
        var q = new DroppableUnreliableQueue(maxSize: 3);
        Assert.False(q.Enqueue(new byte[] { 0x00, 1 }));
        Assert.False(q.Enqueue(new byte[] { 0x00, 2 }));
        Assert.False(q.Enqueue(new byte[] { 0x00, 3 }));
        Assert.True(q.Enqueue(new byte[] { 0x00, 4 }));
        Assert.True(q.Enqueue(new byte[] { 0x00, 5 }));

        Assert.Equal(3, q.Count);
        Assert.Equal(2, q.DroppedCount);

        var values = new List<byte>();
        while (q.TryDequeue(out var item) && item != null)
            values.Add(item[1]);

        Assert.Equal(new byte[] { 3, 4, 5 }, values.ToArray());
    }

    [Fact]
    public void ReplayBuffer_RingWraparound_AndReusableList()
    {
        var buf = new ReplayBuffer(maxFrames: 4, maxBytes: 1024);
        var reusable = new List<ReplayItem>(8);

        for (uint i = 1; i <= 50; i++)
        {
            Assert.Equal(i, buf.Push(new byte[] { 0x01, (byte)i }));
            if (i > 2)
                buf.Acknowledge(i - 2);

            var count = buf.GetFramesAfter(i - 1, reusable);
            Assert.Equal(1, count);
            Assert.Single(reusable);
            Assert.Equal(i, reusable[0].Seq);
            Assert.Equal((byte)i, reusable[0].Payload[1]);
        }

        Assert.Equal(0, buf.GetFramesAfter(50, reusable));
        Assert.Empty(reusable);

        buf.Clear();
        Assert.Equal(0, buf.Count);
        Assert.Equal(0u, buf.LastAssignedSeq);
    }

    [Fact]
    public void DroppableUnreliableQueue_PooledWraparoundAndClear()
    {
        var q = new DroppableUnreliableQueue(maxSize: 3);
        Assert.False(q.EnqueuePooled(new byte[] { 0x00, 1 }));
        Assert.False(q.EnqueuePooled(new byte[] { 0x00, 2 }));
        Assert.False(q.EnqueuePooled(new byte[] { 0x00, 3 }));
        Assert.True(q.EnqueuePooled(new byte[] { 0x00, 4 }));
        Assert.True(q.EnqueuePooled(new byte[] { 0x00, 5 }));

        Assert.Equal(3, q.Count);
        Assert.Equal(2, q.DroppedCount);

        var values = new List<byte>();
        while (q.TryDequeuePooled(out var buf, out var len, out var pooled) && buf != null)
        {
            Assert.True(pooled);
            Assert.Equal(2, len);
            values.Add(buf[1]);
            ArrayPool<byte>.Shared.Return(buf);
        }

        Assert.Equal(new byte[] { 3, 4, 5 }, values.ToArray());

        q.EnqueuePooled(new byte[] { 0x00, 9 });
        q.EnqueuePooled(new byte[] { 0x00, 10 });
        Assert.Equal(2, q.Clear());
        Assert.Equal(0, q.Count);
        Assert.Equal(4, q.DroppedCount);
    }

    [Fact]
    public void ReplayBuffer_TryAcknowledge_TryGetFramesAfter_AndClearResetsMaxEvicted()
    {
        var buf = new ReplayBuffer(maxFrames: 2, maxBytes: 1024);
        var reusable = new List<ReplayItem>(4);

        Assert.Equal(1u, buf.Push(new byte[] { 0x01, 1 }));
        Assert.Equal(2u, buf.Push(new byte[] { 0x01, 2 }));
        Assert.Equal(0u, buf.MaxEvictedSeq);
        Assert.False(buf.HasEvictedAfter(0));

        Assert.True(buf.TryAcknowledge(1, out var maxEvicted));
        Assert.Equal(0u, maxEvicted);
        Assert.Equal(1, buf.Count);

        Assert.True(buf.TryGetFramesAfter(1, reusable, out var count, out maxEvicted));
        Assert.Equal(1, count);
        Assert.Equal(2u, reusable[0].Seq);
        Assert.Equal(0u, maxEvicted);

        Assert.Equal(3u, buf.Push(new byte[] { 0x01, 3 }));
        Assert.Equal(4u, buf.Push(new byte[] { 0x01, 4 })); // evicts seq=2
        Assert.Equal(2u, buf.MaxEvictedSeq);
        Assert.True(buf.HasEvictedAfter(1));
        Assert.False(buf.HasEvictedAfter(2));

        Assert.False(buf.TryAcknowledge(1, out maxEvicted));
        Assert.Equal(2u, maxEvicted);
        Assert.Equal(2, buf.Count);

        Assert.False(buf.TryGetFramesAfter(1, reusable, out count, out maxEvicted));
        Assert.Equal(0, count);
        Assert.Equal(2u, maxEvicted);
        Assert.Empty(reusable);

        Assert.True(buf.TryGetFramesAfter(2, reusable, out count, out maxEvicted));
        Assert.Equal(2, count);
        Assert.Equal(new uint[] { 3, 4 }, reusable.Select(x => x.Seq).ToArray());

        buf.Clear();
        Assert.Equal(0u, buf.MaxEvictedSeq);
        Assert.False(buf.HasEvictedAfter(0));
    }
}
