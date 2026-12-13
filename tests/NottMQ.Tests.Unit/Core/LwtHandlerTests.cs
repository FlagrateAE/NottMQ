using FluentAssertions;
using NottMQ.Core.Configuration;
using NottMQ.Core.Routing;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Core;

public class LwtHandlerTests
{
    [Theory]
    [InlineData(MqttQoS.AtMostOnce)]
    [InlineData(MqttQoS.AtLeastOnce)]
    public async Task UngracefulDisconnect_PublishesWillToMatchingSubscribersWithRetainFalse(MqttQoS willQoS)
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();

        var subConn = new FakeClientConnection();
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie, new BrokerOptions(), retained);
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-1" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("devices/+/status"), MqttQoS.AtLeastOnce)]
        });
        subConn.SentPackets.Clear();

        var pubConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie, new BrokerOptions(), retained);
        await pubHandler.HandlePacketAsync(new ConnectPacket
        {
            ClientId = "dev-1",
            Will = new MqttWill(TopicName.Parse("devices/dev-1/status"), "offline"u8.ToArray(), willQoS, Retain: true)
        });

        await pubHandler.OnDisconnectedAsync();

        // Calling OnDisconnectedAsync again must not publish the Will twice.
        await pubHandler.OnDisconnectedAsync();

        PublishPacket delivered = subConn.SentPackets.Should().ContainSingle()
            .Which.Should().BeOfType<PublishPacket>().Subject;
        delivered.Topic.Value.Should().Be("devices/dev-1/status");
        delivered.Payload.ToArray().Should().Equal("offline"u8.ToArray());
        delivered.QualityOfService.Should().Be(willQoS);
        delivered.Retain.Should().BeFalse();
    }

    [Fact]
    public async Task CleanDisconnect_DoesNotPublishOrRetainWill()
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();

        var subConn = new FakeClientConnection();
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie, new BrokerOptions(), retained);
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-1" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("devices/+/status"), MqttQoS.AtLeastOnce)]
        });
        subConn.SentPackets.Clear();

        var pubConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie, new BrokerOptions(), retained);
        await pubHandler.HandlePacketAsync(new ConnectPacket
        {
            ClientId = "dev-1",
            Will = new MqttWill(TopicName.Parse("devices/dev-1/status"), "offline"u8.ToArray(), MqttQoS.AtLeastOnce, Retain: true)
        });

        await pubHandler.HandlePacketAsync(DisconnectPacket.Instance);
        await pubHandler.OnDisconnectedAsync();

        subConn.SentPackets.Should().BeEmpty();
        retained.Count.Should().Be(0);
    }

    [Fact]
    public async Task UngracefulDisconnect_WithWillRetain_StoresAndClearsRetainedMessage()
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();

        var devConn = new FakeClientConnection();
        var devHandler = new MqttConnectionHandler(devConn, sessions, trie, new BrokerOptions(), retained);
        await devHandler.HandlePacketAsync(new ConnectPacket
        {
            ClientId = "dev-1",
            Will = new MqttWill(TopicName.Parse("devices/dev-1/status"), "offline"u8.ToArray(), MqttQoS.AtLeastOnce, Retain: true)
        });
        await devHandler.OnDisconnectedAsync();

        retained.Count.Should().Be(1);

        // New subscriber receives the retained Will with RETAIN = 1.
        var lateSubConn = new FakeClientConnection();
        var lateSubHandler = new MqttConnectionHandler(lateSubConn, sessions, trie, new BrokerOptions(), retained);
        await lateSubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "late-sub" });
        await lateSubHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("devices/dev-1/status"), MqttQoS.AtMostOnce)]
        });

        PublishPacket retainedDelivery = lateSubConn.SentPackets.OfType<PublishPacket>().Should().ContainSingle().Subject;
        retainedDelivery.Retain.Should().BeTrue();
        retainedDelivery.Payload.ToArray().Should().Equal("offline"u8.ToArray());

        // A second ungraceful disconnect with empty retained Will clears the retained message.
        var clearConn = new FakeClientConnection();
        var clearHandler = new MqttConnectionHandler(clearConn, sessions, trie, new BrokerOptions(), retained);
        await clearHandler.HandlePacketAsync(new ConnectPacket
        {
            ClientId = "dev-2",
            Will = new MqttWill(TopicName.Parse("devices/dev-1/status"), ReadOnlyMemory<byte>.Empty, MqttQoS.AtMostOnce, Retain: true)
        });
        await clearHandler.OnDisconnectedAsync();

        retained.Count.Should().Be(0);
    }

    [Fact]
    public async Task UngracefulDisconnect_WithQoS1Will_QueuesForOfflinePersistentSubscriber()
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();

        var subConn1 = new FakeClientConnection();
        var subHandler1 = new MqttConnectionHandler(subConn1, sessions, trie, new BrokerOptions(), retained);
        await subHandler1.HandlePacketAsync(new ConnectPacket { ClientId = "persist-sub", CleanSession = false });
        await subHandler1.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("devices/+/status"), MqttQoS.AtLeastOnce)]
        });
        await subHandler1.HandlePacketAsync(DisconnectPacket.Instance);
        await subHandler1.OnDisconnectedAsync();

        var pubConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie, new BrokerOptions(), retained);
        await pubHandler.HandlePacketAsync(new ConnectPacket
        {
            ClientId = "dev-1",
            Will = new MqttWill(TopicName.Parse("devices/dev-1/status"), "offline"u8.ToArray(), MqttQoS.AtLeastOnce)
        });
        await pubHandler.OnDisconnectedAsync();

        // Reconnect persistent subscriber -> receives queued QoS 1 Will.
        var subConn2 = new FakeClientConnection();
        var subHandler2 = new MqttConnectionHandler(subConn2, sessions, trie, new BrokerOptions(), retained);
        await subHandler2.HandlePacketAsync(new ConnectPacket { ClientId = "persist-sub", CleanSession = false });

        PublishPacket queued = subConn2.SentPackets.OfType<PublishPacket>().Should().ContainSingle().Subject;
        queued.Topic.Value.Should().Be("devices/dev-1/status");
        queued.Payload.ToArray().Should().Equal("offline"u8.ToArray());
        queued.QualityOfService.Should().Be(MqttQoS.AtLeastOnce);
    }

    [Fact]
    public async Task UngracefulDisconnect_CleanSessionClientSubscribedToOwnWillTopic_DoesNotReceiveOwnWill()
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();

        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, sessions, trie, new BrokerOptions(), retained);
        await handler.HandlePacketAsync(new ConnectPacket
        {
            ClientId = "self-sub",
            CleanSession = true,
            Will = new MqttWill(TopicName.Parse("devices/self/status"), "offline"u8.ToArray(), MqttQoS.AtMostOnce)
        });
        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("devices/self/status"), MqttQoS.AtMostOnce)]
        });
        conn.SentPackets.Clear();

        await handler.OnDisconnectedAsync();

        conn.SentPackets.Should().BeEmpty();
    }

    [Fact]
    public async Task SessionTakeover_PublishesEvictedClientWill()
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();

        var subConn = new FakeClientConnection();
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie, new BrokerOptions(), retained);
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-1" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("devices/dev-1/status"), MqttQoS.AtMostOnce)]
        });
        subConn.SentPackets.Clear();

        var oldConn = new FakeClientConnection("old");
        var oldHandler = new MqttConnectionHandler(oldConn, sessions, trie, new BrokerOptions(), retained);
        await oldHandler.HandlePacketAsync(new ConnectPacket
        {
            ClientId = "dev-1",
            Will = new MqttWill(TopicName.Parse("devices/dev-1/status"), "takeover-lwt"u8.ToArray(), MqttQoS.AtMostOnce)
        });

        var newConn = new FakeClientConnection("new");
        var newHandler = new MqttConnectionHandler(newConn, sessions, trie, new BrokerOptions(), retained);
        await newHandler.HandlePacketAsync(new ConnectPacket { ClientId = "dev-1" });

        // Simulates TcpClientConnection finally block after oldConn was closed for session takeover.
        await oldHandler.OnDisconnectedAsync();

        PublishPacket delivered = subConn.SentPackets.Should().ContainSingle()
            .Which.Should().BeOfType<PublishPacket>().Subject;
        delivered.Payload.ToArray().Should().Equal("takeover-lwt"u8.ToArray());
    }

    [Fact]
    public async Task SessionTakeover_PublishesWillBeforeNewSessionRegisters_AndLateDisconnectDoesNotOverwriteRetained()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();
        TopicName statusTopic = TopicName.Parse("devices/dev-1/status");

        var observerConn = new FakeClientConnection("obs");
        var observer = new MqttConnectionHandler(observerConn, sessions, trie, new BrokerOptions(), retained);
        await observer.HandlePacketAsync(new ConnectPacket { ClientId = "observer" });
        await observer.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("devices/dev-1/status"), MqttQoS.AtLeastOnce)]
        });
        observerConn.SentPackets.Clear();

        var oldConn = new FakeClientConnection("old");
        var oldHandler = new MqttConnectionHandler(oldConn, sessions, trie, new BrokerOptions(), retained);
        await oldHandler.HandlePacketAsync(new ConnectPacket
        {
            ClientId = "dev-1",
            CleanSession = false,
            Will = new MqttWill(statusTopic, "offline"u8.ToArray(), MqttQoS.AtLeastOnce, Retain: true)
        });
        await oldHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("devices/dev-1/status"), MqttQoS.AtLeastOnce)]
        });

        // Reconnect with same ClientId and CleanSession = 0 (reuses SessionId) BEFORE oldHandler.OnDisconnectedAsync runs.
        var newConn = new FakeClientConnection("new");
        var newHandler = new MqttConnectionHandler(newConn, sessions, trie, new BrokerOptions(), retained);
        await newHandler.HandlePacketAsync(new ConnectPacket { ClientId = "dev-1", CleanSession = false });

        // Observer already received the Will during takeover, and the new session did not receive its own stale Will.
        observerConn.SentPackets.OfType<PublishPacket>().Should().ContainSingle()
            .Which.Payload.ToArray().Should().Equal("offline"u8.ToArray());
        newConn.SentPackets.OfType<PublishPacket>().Should().BeEmpty();

        // New session publishes retained "online" status.
        await newHandler.HandlePacketAsync(PublishPacket.CreateQoS0(statusTopic, "online"u8.ToArray(), retain: true));

        // Late OnDisconnectedAsync on the evicted handler must NOT re-publish the old Will or overwrite "online".
        await oldHandler.OnDisconnectedAsync();

        retained.TryGet(statusTopic, out RetainedMessage? stored).Should().BeTrue();
        stored!.Payload.ToArray().Should().Equal("online"u8.ToArray());
        observerConn.SentPackets.OfType<PublishPacket>().Should().HaveCount(2);
    }
}
