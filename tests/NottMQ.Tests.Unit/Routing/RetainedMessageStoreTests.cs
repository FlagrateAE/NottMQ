using NottMQ.Core.Routing;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Routing;

public class RetainedMessageStoreTests
{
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
}
