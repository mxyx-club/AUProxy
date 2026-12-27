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
}
