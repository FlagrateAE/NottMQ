using NottMQ.Core.Configuration;
using NottMQ.Core.Routing;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Routing;

public class RetainedMessageStoreTests
{
    [Fact]
    public void BrokerOptions_Defaults_HaveExpectedRetainedCaps()
    {
        var options = new BrokerOptions();
        Assert.Equal(10_000, options.MaxRetainedMessages);
        Assert.Equal(16 * 1024 * 1024, options.MaxRetainedBytes);

        using var store = new RetainedMessageStore(options);
        Assert.Equal(0, store.Count);
        Assert.Equal(0, store.TotalBytes);
    }

    [Fact]
    public void RetainedMessage_GuardsAndProperties_WorkAsExpected()
    {
        TopicName topic = TopicName.Parse("a/b");
        DateTime ts = new(2026, 12, 13, 12, 0, 0, DateTimeKind.Utc);

        var msg = new RetainedMessage(topic, new byte[] { 1, 2 }, MqttQoS.ExactlyOnce, ts);
        Assert.Equal(topic, msg.Topic);
        Assert.Equal(MqttQoS.ExactlyOnce, msg.QualityOfService);
        Assert.Equal(ts, msg.StoredAtUtc);
        Assert.Equal(2, msg.EstimatedBytes);

        Assert.Throws<ArgumentNullException>(() => new RetainedMessage(null!, new byte[] { 1 }, MqttQoS.AtMostOnce, ts));
        Assert.Throws<ArgumentOutOfRangeException>(() => new RetainedMessage(topic, new byte[] { 1 }, (MqttQoS)3, ts));
    }

    [Fact]
    public void Set_StoresAndOverwritesMessage_DefensivelyCopyingPayload()
    {
        using var store = new RetainedMessageStore();
        TopicName topic = TopicName.Parse("sensors/room1/temp");
        byte[] buffer = [1, 2, 3];

        Assert.True(store.Set(topic, buffer, MqttQoS.AtMostOnce));
        buffer[0] = 99;

        Assert.Equal(1, store.Count);
        Assert.Equal(3, store.TotalBytes);
        Assert.True(store.TryGet(topic, out RetainedMessage? stored));
        Assert.NotNull(stored);
        Assert.Equal([1, 2, 3], stored.Payload.ToArray());
        Assert.Equal(MqttQoS.AtMostOnce, stored.QualityOfService);

        byte[] updated = [10, 20, 30, 40];
        Assert.True(store.Set(topic, updated, MqttQoS.AtLeastOnce));

        Assert.Equal(1, store.Count);
        Assert.Equal(4, store.TotalBytes);
        Assert.True(store.TryGet(topic, out RetainedMessage? replaced));
        Assert.NotNull(replaced);
        Assert.Equal([10, 20, 30, 40], replaced.Payload.ToArray());
        Assert.Equal(MqttQoS.AtLeastOnce, replaced.QualityOfService);
    }

    [Fact]
    public void Set_EmptyPayload_ClearsExistingAndDoesNotStore()
    {
        using var store = new RetainedMessageStore();
        TopicName topic = TopicName.Parse("sensors/room1/temp");

        Assert.True(store.Set(topic, new byte[] { 1, 2 }, MqttQoS.AtMostOnce));
        Assert.False(store.Set(topic, ReadOnlyMemory<byte>.Empty, MqttQoS.AtMostOnce));

        Assert.Equal(0, store.Count);
        Assert.Equal(0, store.TotalBytes);
        Assert.False(store.TryGet(topic, out _));
    }

    [Fact]
    public void Match_SupportsExactPlusMultiLevelAndTrailingSlash()
    {
        using var store = new RetainedMessageStore();
        store.Set(TopicName.Parse("sport/tennis/player1"), "p1"u8.ToArray(), MqttQoS.AtMostOnce);
        store.Set(TopicName.Parse("sport/tennis/player1/ranking"), "r1"u8.ToArray(), MqttQoS.AtLeastOnce);
        store.Set(TopicName.Parse("sport/tennis/player1/score/wimbledon"), "w1"u8.ToArray(), MqttQoS.AtMostOnce);
        store.Set(TopicName.Parse("sport/tennis/player2"), "p2"u8.ToArray(), MqttQoS.AtMostOnce);
        store.Set(TopicName.Parse("a/"), "empty-tail"u8.ToArray(), MqttQoS.AtMostOnce);

        IReadOnlyList<RetainedMessage> multi = store.Match(TopicFilter.Parse("sport/tennis/player1/#"));
        Assert.Equal(
            ["sport/tennis/player1", "sport/tennis/player1/ranking", "sport/tennis/player1/score/wimbledon"],
            multi.Select(m => m.Topic.Value).ToArray());

        IReadOnlyList<RetainedMessage> plus = store.Match(TopicFilter.Parse("sport/tennis/+"));
        Assert.Equal(
            ["sport/tennis/player1", "sport/tennis/player2"],
            plus.Select(m => m.Topic.Value).ToArray());

        IReadOnlyList<RetainedMessage> emptyLevel = store.Match(TopicFilter.Parse("a/+"));
        Assert.Equal(["a/"], emptyLevel.Select(m => m.Topic.Value).ToArray());
    }

    [Fact]
    public void Match_IsolatesSystemTopicsFromLeadingWildcards()
    {
        using var store = new RetainedMessageStore();
        store.Set(TopicName.Parse("$SYS/broker/clients"), "42"u8.ToArray(), MqttQoS.AtMostOnce);
        store.Set(TopicName.Parse("app/clients"), "10"u8.ToArray(), MqttQoS.AtMostOnce);

        Assert.Equal(["app/clients"], store.Match(TopicFilter.Parse("#")).Select(m => m.Topic.Value).ToArray());
        Assert.Equal(["app/clients"], store.Match(TopicFilter.Parse("+/clients")).Select(m => m.Topic.Value).ToArray());
        Assert.Equal(["$SYS/broker/clients"], store.Match(TopicFilter.Parse("$SYS/#")).Select(m => m.Topic.Value).ToArray());
        Assert.Equal(["$SYS/broker/clients"], store.Match(TopicFilter.Parse("$SYS/+/clients")).Select(m => m.Topic.Value).ToArray());
    }

    [Fact]
    public void Set_EnforcesMaxRetainedMessagesAndBytes()
    {
        using var store = new RetainedMessageStore(maxRetainedMessages: 2, maxRetainedBytes: 6);
        TopicName t1 = TopicName.Parse("t/1");
        TopicName t2 = TopicName.Parse("t/2");
        TopicName t3 = TopicName.Parse("t/3");

        Assert.True(store.Set(t1, new byte[] { 1, 2, 3 }, MqttQoS.AtMostOnce));
        Assert.False(store.Set(t2, new byte[] { 1, 2, 3, 4 }, MqttQoS.AtMostOnce)); // Exceeds 6 bytes
        Assert.True(store.Set(t2, new byte[] { 4, 5, 6 }, MqttQoS.AtMostOnce));
        Assert.False(store.Set(t3, new byte[] { 7 }, MqttQoS.AtMostOnce)); // Exceeds 2 messages

        Assert.Equal(2, store.Count);
        Assert.Equal(6, store.TotalBytes);

        // Clearing t1 frees room for t3.
        Assert.True(store.Clear(t1));
        Assert.True(store.Set(t3, new byte[] { 7, 8 }, MqttQoS.AtMostOnce));
        Assert.Equal(2, store.Count);
        Assert.Equal(5, store.TotalBytes);
    }

    [Fact]
    public async Task ConcurrentSetClearAndMatch_MaintainsConsistentTotals()
    {
        using var store = new RetainedMessageStore(maxRetainedMessages: 0, maxRetainedBytes: 0);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(1));

        Task[] writers = Enumerable.Range(0, 4).Select(w => Task.Run(() =>
        {
            int i = 0;
            while (!cts.IsCancellationRequested)
            {
                TopicName topic = TopicName.Parse($"bench/w{w}/{i % 10}");
                if ((i & 3) == 0)
                {
                    store.Clear(topic);
                }
                else
                {
                    store.Set(topic, new byte[8], MqttQoS.AtMostOnce);
                }
                i++;
            }
        })).ToArray();

        Task reader = Task.Run(() =>
        {
            TopicFilter all = TopicFilter.Parse("bench/#");
            while (!cts.IsCancellationRequested)
            {
                IReadOnlyList<RetainedMessage> snapshot = store.Match(all);
                Assert.True(snapshot.Count <= 40);
            }
        });

        await Task.WhenAll([.. writers, reader]);
        Assert.Equal(store.Count * 8L, store.TotalBytes);
    }

    [Fact]
    public void Set_GuardsExplicitTimestampAndClearAll_WorkAsExpected()
    {
        using var store = new RetainedMessageStore();
        TopicName topic = TopicName.Parse("sensors/ts");
        DateTime customTime = new(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc);

        Assert.Throws<ArgumentNullException>(() => store.Set(null!, new byte[] { 1 }, MqttQoS.AtMostOnce));
        Assert.Throws<ArgumentOutOfRangeException>(() => store.Set(topic, new byte[] { 1 }, (MqttQoS)3));
        Assert.Throws<ArgumentNullException>(() => store.Clear(null!));
        Assert.Throws<ArgumentNullException>(() => store.TryGet(null!, out _));
        Assert.Throws<ArgumentNullException>(() => store.Match(null!));

        Assert.Empty(store.Match(TopicFilter.Parse("#")));
        Assert.False(store.Clear(topic));

        Assert.True(store.Set(topic, new byte[] { 9 }, MqttQoS.AtMostOnce, customTime));
        Assert.True(store.TryGet(topic, out RetainedMessage? stored));
        Assert.Equal(customTime, stored!.StoredAtUtc);

        store.ClearAll();
        Assert.Equal(0, store.Count);
        Assert.Equal(0, store.TotalBytes);
        Assert.False(store.TryGet(topic, out _));
    }

    [Fact]
    public void Set_UpdateExistingTopic_RespectsByteCapAndExactBoundaries()
    {
        using var store = new RetainedMessageStore(maxRetainedMessages: 1, maxRetainedBytes: 4);
        TopicName topic = TopicName.Parse("cap/exact");

        Assert.True(store.Set(topic, new byte[] { 1, 2, 3, 4 }, MqttQoS.AtMostOnce));
        Assert.Equal(4, store.TotalBytes);

        // Updating existing topic with <= maxRetainedBytes succeeds even when count == 1.
        Assert.True(store.Set(topic, new byte[] { 5, 6, 7, 8 }, MqttQoS.AtLeastOnce));
        Assert.Equal(4, store.TotalBytes);

        // Updating existing topic beyond maxRetainedBytes fails and preserves old payload.
        Assert.False(store.Set(topic, new byte[] { 1, 2, 3, 4, 5 }, MqttQoS.AtMostOnce));
        Assert.Equal(4, store.TotalBytes);
        Assert.True(store.TryGet(topic, out RetainedMessage? preserved));
        Assert.Equal([5, 6, 7, 8], preserved!.Payload.ToArray());

        // Non-positive caps disable limits.
        using var unbounded = new RetainedMessageStore(maxRetainedMessages: -1, maxRetainedBytes: -1);
        Assert.True(unbounded.Set(TopicName.Parse("u/1"), new byte[16], MqttQoS.AtMostOnce));
        Assert.True(unbounded.Set(TopicName.Parse("u/2"), new byte[16], MqttQoS.AtMostOnce));
        Assert.Equal(2, unbounded.Count);
    }

    [Fact]
    public void Match_HandlesLengthMismatchesAndLexicographicSorting()
    {
        using var store = new RetainedMessageStore();
        store.Set(TopicName.Parse("b/1"), "b"u8.ToArray(), MqttQoS.AtMostOnce);
        store.Set(TopicName.Parse("a/1"), "a"u8.ToArray(), MqttQoS.AtMostOnce);
        store.Set(TopicName.Parse("a/1/deep"), "deep"u8.ToArray(), MqttQoS.AtMostOnce);

        // Filter longer than topic without '#' must not match.
        Assert.Empty(store.Match(TopicFilter.Parse("a/1/deep/extra")));
        // Topic longer than filter without '#' must not match.
        Assert.Equal(["a/1"], store.Match(TopicFilter.Parse("a/1")).Select(m => m.Topic.Value).ToArray());
        // Exact mismatch in middle level must not match.
        Assert.Empty(store.Match(TopicFilter.Parse("a/2/deep")));
        // Results are sorted lexicographically.
        Assert.Equal(["a/1", "b/1"], store.Match(TopicFilter.Parse("+/1")).Select(m => m.Topic.Value).ToArray());
    }

    [Fact]
    public void DisposedStore_ThrowsObjectDisposedExceptionAndAllowsDoubleDispose()
    {
        var store = new RetainedMessageStore();
        TopicName topic = TopicName.Parse("disp/1");
        store.Dispose();
        store.Dispose(); // Idempotent.

        Assert.Throws<ObjectDisposedException>(() => _ = store.Count);
        Assert.Throws<ObjectDisposedException>(() => _ = store.TotalBytes);
        Assert.Throws<ObjectDisposedException>(() => store.Set(topic, new byte[] { 1 }, MqttQoS.AtMostOnce));
        Assert.Throws<ObjectDisposedException>(() => store.Clear(topic));
        Assert.Throws<ObjectDisposedException>(() => store.TryGet(topic, out _));
        Assert.Throws<ObjectDisposedException>(() => store.Match(TopicFilter.Parse("#")));
        Assert.Throws<ObjectDisposedException>(() => store.ClearAll());
    }
}
