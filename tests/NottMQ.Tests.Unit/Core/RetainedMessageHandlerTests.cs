using FluentAssertions;
using NottMQ.Core.Configuration;
using NottMQ.Core.Routing;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Core;

public class RetainedMessageHandlerTests
{
    [Fact]
    public async Task PublishWithRetain_StoresMessageAndDeliversLiveWithRetainFalse()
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
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce)]
        });
        subConn.SentPackets.Clear();

        var pubConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie, new BrokerOptions(), retained);
        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub-1" });
        await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS0(
            TopicName.Parse("sensors/temp"),
            "21.5"u8.ToArray(),
            retain: true));

        // [MQTT-3.3.1-9] Live-forwarded PUBLISH to existing subscribers has RETAIN = 0.
        PublishPacket delivered = subConn.SentPackets.Should().ContainSingle()
            .Which.Should().BeOfType<PublishPacket>().Subject;
        delivered.Retain.Should().BeFalse();
        delivered.Payload.ToArray().Should().Equal("21.5"u8.ToArray());

        retained.Count.Should().Be(1);
    }

    [Fact]
    public async Task PublishWithRetainAndEmptyPayload_ClearsRetainedMessageAndStillForwardsLive()
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();

        var pubConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie, new BrokerOptions(), retained);
        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub-1" });
        await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS0(
            TopicName.Parse("sensors/temp"),
            "21.5"u8.ToArray(),
            retain: true));
        retained.Count.Should().Be(1);

        var liveSubConn = new FakeClientConnection();
        var liveSubHandler = new MqttConnectionHandler(liveSubConn, sessions, trie, new BrokerOptions(), retained);
        await liveSubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-live" });
        await liveSubHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce)]
        });
        // Clear SUBACK + initial retained delivery from sub-live's sent list.
        liveSubConn.SentPackets.Clear();

        await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS0(
            TopicName.Parse("sensors/temp"),
            ReadOnlyMemory<byte>.Empty,
            retain: true));

        retained.Count.Should().Be(0);
        PublishPacket liveClear = liveSubConn.SentPackets.Should().ContainSingle()
            .Which.Should().BeOfType<PublishPacket>().Subject;
        liveClear.Payload.Length.Should().Be(0);
        liveClear.Retain.Should().BeFalse();

        // New subscriber after clear receives only SUBACK.
        var lateSubConn = new FakeClientConnection();
        var lateSubHandler = new MqttConnectionHandler(lateSubConn, sessions, trie, new BrokerOptions(), retained);
        await lateSubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-late" });
        await lateSubHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(2),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce)]
        });
        lateSubConn.SentPackets.Should().HaveCount(2); // CONNACK + SUBACK
        lateSubConn.SentPackets[1].Should().BeOfType<SubAckPacket>();
    }

    [Fact]
    public async Task Subscribe_DeliversMatchingRetainedMessagesAfterSubAckWithRetainTrue()
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();

        retained.Set(TopicName.Parse("home/kitchen/temp"), "22"u8.ToArray(), MqttQoS.AtMostOnce);
        retained.Set(TopicName.Parse("home/living/temp"), "24"u8.ToArray(), MqttQoS.AtMostOnce);

        var subConn = new FakeClientConnection();
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie, new BrokerOptions(), retained);
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-1" });
        subConn.SentPackets.Clear();

        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(10),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("home/+/temp"), MqttQoS.AtMostOnce)]
        });

        subConn.SentPackets.Should().HaveCount(3);
        subConn.SentPackets[0].Should().BeOfType<SubAckPacket>();

        var p1 = subConn.SentPackets[1].Should().BeOfType<PublishPacket>().Subject;
        var p2 = subConn.SentPackets[2].Should().BeOfType<PublishPacket>().Subject;
        p1.Retain.Should().BeTrue();
        p2.Retain.Should().BeTrue();
        p1.Topic.Value.Should().Be("home/kitchen/temp");
        p2.Topic.Value.Should().Be("home/living/temp");
    }

    [Fact]
    public async Task Subscribe_DowngradesRetainedQoS_ToGrantedQoSAndTracksQoS1Inflight()
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();

        retained.Set(TopicName.Parse("alerts/fire"), "high"u8.ToArray(), MqttQoS.AtLeastOnce);

        // QoS 0 subscriber gets downgraded QoS 0 retained message.
        var qos0Conn = new FakeClientConnection();
        var qos0Handler = new MqttConnectionHandler(qos0Conn, sessions, trie, new BrokerOptions(), retained);
        await qos0Handler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-qos0" });
        qos0Conn.SentPackets.Clear();
        await qos0Handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("alerts/#"), MqttQoS.AtMostOnce)]
        });

        var qos0Delivered = qos0Conn.SentPackets[1].Should().BeOfType<PublishPacket>().Subject;
        qos0Delivered.QualityOfService.Should().Be(MqttQoS.AtMostOnce);
        qos0Delivered.Retain.Should().BeTrue();
        qos0Handler.Session!.InflightQoS1Count.Should().Be(0);

        // QoS 1 subscriber gets QoS 1 retained message tracked for PUBACK.
        var qos1Conn = new FakeClientConnection();
        var qos1Handler = new MqttConnectionHandler(qos1Conn, sessions, trie, new BrokerOptions(), retained);
        await qos1Handler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-qos1" });
        qos1Conn.SentPackets.Clear();
        await qos1Handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(2),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("alerts/#"), MqttQoS.AtLeastOnce)]
        });

        var qos1Delivered = qos1Conn.SentPackets[1].Should().BeOfType<PublishPacket>().Subject;
        qos1Delivered.QualityOfService.Should().Be(MqttQoS.AtLeastOnce);
        qos1Delivered.Retain.Should().BeTrue();
        qos1Delivered.PacketId.Should().NotBeNull();
        qos1Handler.Session!.InflightQoS1Count.Should().Be(1);

        await qos1Handler.HandlePacketAsync(new PubAckPacket { PacketId = qos1Delivered.PacketId!.Value });
        qos1Handler.Session.InflightQoS1Count.Should().Be(0);
    }

    [Fact]
    public async Task PublishWithRetainQoS1_SendsPubAckAndStoresQoS1Retained()
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();

        var pubConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie, new BrokerOptions(), retained);
        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub-qos1" });
        pubConn.SentPackets.Clear();

        await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS1(
            TopicName.Parse("events/boot"),
            PacketId.Parse(7),
            "ok"u8.ToArray(),
            retain: true));

        pubConn.SentPackets.Should().ContainSingle()
            .Which.Should().BeOfType<PubAckPacket>()
            .Which.PacketId.Value.Should().Be(7);

        retained.TryGet(TopicName.Parse("events/boot"), out RetainedMessage? stored).Should().BeTrue();
        stored!.QualityOfService.Should().Be(MqttQoS.AtLeastOnce);
    }

    [Fact]
    public async Task Subscribe_MultipleFilters_DeliversRetainedForEachFilter()
    {
        var sessions = new SessionManager();
        var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();
        retained.Set(TopicName.Parse("f/one"), "1"u8.ToArray(), MqttQoS.AtMostOnce);
        retained.Set(TopicName.Parse("f/two"), "2"u8.ToArray(), MqttQoS.AtMostOnce);

        var subConn = new FakeClientConnection();
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie, new BrokerOptions(), retained);
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-multi" });
        subConn.SentPackets.Clear();

        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(9),
            Subscriptions =
            [
                new TopicSubscription(TopicFilter.Parse("f/one"), MqttQoS.AtMostOnce),
                new TopicSubscription(TopicFilter.Parse("f/two"), MqttQoS.AtLeastOnce)
            ]
        });

        subConn.SentPackets.Should().HaveCount(3);
        subConn.SentPackets[0].Should().BeOfType<SubAckPacket>();
        subConn.SentPackets[1].Should().BeOfType<PublishPacket>().Which.Topic.Value.Should().Be("f/one");
        subConn.SentPackets[2].Should().BeOfType<PublishPacket>().Which.Topic.Value.Should().Be("f/two");
    }
}
