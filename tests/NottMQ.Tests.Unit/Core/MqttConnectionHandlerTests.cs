using FluentAssertions;
using NottMQ.Core.Routing;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Codecs;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Core;

public class MqttConnectionHandlerTests
{
    [Fact]
    public async Task HandlePacket_FirstPacketNotConnect_ClosesWithoutConnAck()
    {
        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, new SessionManager());

        await handler.HandlePacketAsync(PingReqPacket.Instance);

        conn.IsClosed.Should().BeTrue();
        conn.SentPackets.Should().BeEmpty();
        handler.Session.Should().BeNull();
    }

    [Fact]
    public async Task HandlePacket_SecondConnect_ClosesConnection()
    {
        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, new SessionManager());

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });

        conn.IsClosed.Should().BeTrue();
        conn.SentPackets.Should().ContainSingle()
            .Which.Should().BeOfType<ConnAckPacket>();
    }

    [Theory]
    [InlineData("MQTT", 3)]
    [InlineData("MQIsdp", 4)]
    public async Task HandlePacket_InvalidProtocol_SendsUnacceptableProtocolVersionAndCloses(
        string protocolName,
        byte protocolLevel)
    {
        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, new SessionManager());

        await handler.HandlePacketAsync(new ConnectPacket
        {
            ClientId = "client-1",
            ProtocolName = protocolName,
            ProtocolLevel = protocolLevel
        });

        conn.IsClosed.Should().BeTrue();
        conn.SentPackets.Should().ContainSingle()
            .Which.Should().BeEquivalentTo(new ConnAckPacket
            {
                SessionPresent = false,
                ReturnCode = ConnectReturnCode.UnacceptableProtocolVersion
            });
    }

    [Fact]
    public async Task HandlePacket_EmptyClientIdCleanSessionFalse_SendsIdentifierRejectedAndCloses()
    {
        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, new SessionManager());

        await handler.HandlePacketAsync(new ConnectPacket
        {
            ClientId = string.Empty,
            CleanSession = false
        });

        conn.IsClosed.Should().BeTrue();
        conn.SentPackets.Should().ContainSingle()
            .Which.Should().BeEquivalentTo(new ConnAckPacket
            {
                SessionPresent = false,
                ReturnCode = ConnectReturnCode.IdentifierRejected
            });
    }

    [Fact]
    public async Task HandlePacket_ValidConnect_SendsConnAckAccepted()
    {
        var conn = new FakeClientConnection();
        var sessions = new SessionManager();
        var handler = new MqttConnectionHandler(conn, sessions);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });

        conn.IsClosed.Should().BeFalse();
        handler.Session.Should().NotBeNull();
        sessions.ActiveSessionCount.Should().Be(1);
        conn.SentPackets.Should().ContainSingle()
            .Which.Should().BeEquivalentTo(new ConnAckPacket
            {
                SessionPresent = false,
                ReturnCode = ConnectReturnCode.Accepted
            });
    }

    [Fact]
    public async Task HandlePacket_PingReq_SendsPingRespAndUpdatesActivity()
    {
        var clock = new FakeTimeProvider();
        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, new SessionManager(clock));

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        DateTime beforePing = handler.Session!.LastActivityUtc;

        clock.Advance(TimeSpan.FromSeconds(5));
        await handler.HandlePacketAsync(PingReqPacket.Instance);

        conn.IsClosed.Should().BeFalse();
        handler.Session.LastActivityUtc.Should().BeAfter(beforePing);
        handler.Session.LastActivityUtc.Should().Be(beforePing.AddSeconds(5));
        conn.SentPackets.Should().HaveCount(2);
        conn.SentPackets[1].Should().BeSameAs(PingRespPacket.Instance);
    }

    [Fact]
    public async Task HandlePacket_NonPingPacket_UpdatesActivity()
    {
        var clock = new FakeTimeProvider();
        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, new SessionManager(clock));

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1", KeepAliveSeconds = 10 });
        DateTime before = handler.Session!.LastActivityUtc;

        clock.Advance(TimeSpan.FromSeconds(2));
        await handler.HandlePacketAsync(new PubAckPacket { PacketId = PacketId.Parse(1) });

        handler.Session.LastActivityUtc.Should().BeAfter(before);
    }

    [Fact]
    public async Task HandlePacket_WhitespaceClientId_SendsExactlyOneConnAck()
    {
        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, new SessionManager());

        Func<Task> act = async () => await handler.HandlePacketAsync(new ConnectPacket { ClientId = " " });

        await act.Should().NotThrowAsync();
        conn.SentPackets.Should().ContainSingle().Which.Should().BeOfType<ConnAckPacket>();
    }

    public static TheoryData<MqttPacket> ServerToClientPackets => new()
    {
        new ConnAckPacket { ReturnCode = ConnectReturnCode.Accepted },
        new SubAckPacket { PacketId = PacketId.Parse(1), ReturnCodes = [SubscribeReturnCode.SuccessQoS0] },
        new UnsubAckPacket { PacketId = PacketId.Parse(1) },
        PingRespPacket.Instance
    };

    [Theory]
    [MemberData(nameof(ServerToClientPackets))]
    public async Task HandlePacket_ServerToClientPacketFromClient_ClosesConnection(MqttPacket packet)
    {
        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, new SessionManager());
        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });

        await handler.HandlePacketAsync(packet);

        conn.IsClosed.Should().BeTrue();
    }

    [Fact]
    public async Task HandlePacket_AfterDisconnect_IsIgnored()
    {
        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, new SessionManager());
        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await handler.HandlePacketAsync(DisconnectPacket.Instance);

        await handler.HandlePacketAsync(PingReqPacket.Instance);

        handler.IsClosed.Should().BeTrue();
        conn.IsClosed.Should().BeTrue();
        conn.SentPackets.Should().ContainSingle().Which.Should().BeOfType<ConnAckPacket>();
    }

    [Fact]
    public async Task WireByteTable_DecoderIntoHandler_ProducesExpectedResponses()
    {
        // [MQTT-3.1.2-2] CONNECT with Protocol Level 3 -> CONNACK 0x01 and close.
        var conn = new FakeClientConnection();
        using var handler = new MqttConnectionHandler(conn, new SessionManager());
        byte[] level3Connect =
        [
            0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
            0x03, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'1'
        ];
        var seq = new System.Buffers.ReadOnlySequence<byte>(level3Connect);
        MqttDecoder.TryDecode(ref seq, out MqttPacket? decoded).Should().BeTrue();
        await handler.HandlePacketAsync(decoded!);

        conn.IsClosed.Should().BeTrue();
        conn.SentPackets.Should().ContainSingle().Which.Should().BeEquivalentTo(new ConnAckPacket
        {
            SessionPresent = false,
            ReturnCode = ConnectReturnCode.UnacceptableProtocolVersion
        });
    }

    [Fact]
    public async Task HandlePacket_Disconnect_MarksCleanDisconnectAndCloses()
    {
        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, new SessionManager());

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        ClientSession session = handler.Session!;

        await handler.HandlePacketAsync(DisconnectPacket.Instance);

        session.IsCleanDisconnect.Should().BeTrue();
        conn.IsClosed.Should().BeTrue();
    }

    [Fact]
    public async Task OnDisconnectedAsync_RemovesSessionFromManager()
    {
        var conn = new FakeClientConnection();
        var sessions = new SessionManager();
        var handler = new MqttConnectionHandler(conn, sessions);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        sessions.ActiveSessionCount.Should().Be(1);

        await handler.OnDisconnectedAsync();
        await handler.OnDisconnectedAsync();

        handler.Session.Should().BeNull();
        sessions.ActiveSessionCount.Should().Be(0);
    }

    [Fact]
    public async Task OnDisconnectedAsync_RemovesClientSubscriptionsFromTopicTrie()
    {
        var conn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var handler = new MqttConnectionHandler(conn, sessions, trie);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        trie.Subscribe(handler.Session!.Id, TopicFilter.Parse("sensors/+/temp"), MqttQoS.AtMostOnce);
        trie.SubscriptionCount.Should().Be(1);

        await handler.OnDisconnectedAsync();

        trie.SubscriptionCount.Should().Be(0);
    }

    [Fact]
    public async Task SessionTakeover_WithCleanSession_DoesNotDeliverOldSubscriptionsToNewConnection()
    {
        var oldConn = new FakeClientConnection();
        var newConn = new FakeClientConnection();
        var pubConn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var oldHandler = new MqttConnectionHandler(oldConn, sessions, trie);
        await oldHandler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await oldHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce)]
        });

        var newHandler = new MqttConnectionHandler(newConn, sessions, trie);
        await newHandler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });

        // New connection never subscribed; publishing must not deliver to it even before old cleanup runs.
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "publisher" });
        await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS0(TopicName.Parse("sensors/temp"), "42"u8.ToArray()));

        newConn.SentPackets.Should().ContainSingle(p => p is ConnAckPacket);

        await oldHandler.OnDisconnectedAsync();

        trie.SubscriptionCount.Should().Be(0);
        sessions.ActiveSessionCount.Should().Be(2);
    }

    [Fact]
    public async Task OnDisconnectedAsync_AfterNewSessionSubscribes_DoesNotRemoveNewSessionSubscriptions()
    {
        var oldConn = new FakeClientConnection();
        var newConn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var oldHandler = new MqttConnectionHandler(oldConn, sessions, trie);
        await oldHandler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await oldHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce)]
        });

        var newHandler = new MqttConnectionHandler(newConn, sessions, trie);
        await newHandler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await newHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(2),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtLeastOnce)]
        });

        // Old connection finishes disconnecting after new session subscribed; new session's subscription must remain.
        await oldHandler.OnDisconnectedAsync();

        trie.SubscriptionCount.Should().Be(1);
        trie.Match(TopicName.Parse("sensors/temp"))
            .Should().ContainSingle()
            .Which.Should().Be(new TopicMatch(newHandler.Session!.Id, MqttQoS.AtLeastOnce));
        sessions.ActiveSessionCount.Should().Be(1);
    }

    [Fact]
    public async Task ConcurrentDisconnectAndReconnect_SameClientId_PreservesNewSessionSubscription()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        TopicFilter filter = TopicFilter.Parse("race/topic");
        TopicName topic = TopicName.Parse("race/topic");

        var pubHandler = new MqttConnectionHandler(new FakeClientConnection(), sessions, trie);
        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "publisher" });

        for (int iteration = 0; iteration < 200; iteration++)
        {
            var oldConn = new FakeClientConnection();
            var oldHandler = new MqttConnectionHandler(oldConn, sessions, trie);
            await oldHandler.HandlePacketAsync(new ConnectPacket { ClientId = "reconnecting-client" });
            await oldHandler.HandlePacketAsync(new SubscribePacket
            {
                PacketId = PacketId.Parse(1),
                Subscriptions = [new TopicSubscription(filter, MqttQoS.AtMostOnce)]
            });

            var newConn = new FakeClientConnection();
            var newHandler = new MqttConnectionHandler(newConn, sessions, trie);

            using var barrier = new Barrier(2);
            Task disconnectTask = Task.Run(async () =>
            {
                barrier.SignalAndWait();
                await oldHandler.OnDisconnectedAsync();
            });
            Task reconnectTask = Task.Run(async () =>
            {
                barrier.SignalAndWait();
                await newHandler.HandlePacketAsync(new ConnectPacket { ClientId = "reconnecting-client" });
                await newHandler.HandlePacketAsync(new SubscribePacket
                {
                    PacketId = PacketId.Parse(2),
                    Subscriptions = [new TopicSubscription(filter, MqttQoS.AtMostOnce)]
                });
            });

            await Task.WhenAll(disconnectTask, reconnectTask);

            await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS0(topic, new byte[] { 1 }));
            newConn.SentPackets.OfType<PublishPacket>().Should().ContainSingle($"iteration {iteration} lost subscription");

            await newHandler.OnDisconnectedAsync();
        }
    }

    [Fact]
    public async Task HandlePacket_Subscribe_RegistersFiltersAndSendsSubAckQoS1()
    {
        var conn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var handler = new MqttConnectionHandler(conn, sessions, trie);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(7),
            Subscriptions =
            [
                new TopicSubscription(TopicFilter.Parse("sensors/+/temp"), MqttQoS.AtLeastOnce)
            ]
        });

        trie.SubscriptionCount.Should().Be(1);
        trie.Match(TopicName.Parse("sensors/room1/temp"))
            .Should().ContainSingle()
            .Which.Should().Be(new TopicMatch(handler.Session!.Id, MqttQoS.AtLeastOnce));

        conn.SentPackets.Should().HaveCount(2);
        conn.SentPackets[1].Should().BeEquivalentTo(new SubAckPacket
        {
            PacketId = PacketId.Parse(7),
            ReturnCodes = [SubscribeReturnCode.SuccessQoS1]
        });
    }

    [Fact]
    public async Task HandlePacket_SubscribeMultipleFilters_PreservesOrderInSubAck()
    {
        var conn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var handler = new MqttConnectionHandler(conn, sessions, trie);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(42),
            Subscriptions =
            [
                new TopicSubscription(TopicFilter.Parse("a/b"), MqttQoS.AtMostOnce),
                new TopicSubscription(TopicFilter.Parse("c/#"), MqttQoS.AtLeastOnce),
                new TopicSubscription(TopicFilter.Parse("d/+"), MqttQoS.ExactlyOnce)
            ]
        });

        trie.SubscriptionCount.Should().Be(3);
        conn.SentPackets[1].Should().BeEquivalentTo(new SubAckPacket
        {
            PacketId = PacketId.Parse(42),
            ReturnCodes =
            [
                SubscribeReturnCode.SuccessQoS0,
                SubscribeReturnCode.SuccessQoS1,
                SubscribeReturnCode.SuccessQoS1
            ]
        });
    }

    [Fact]
    public async Task HandlePacket_Unsubscribe_RemovesFiltersAndSendsUnsubAck()
    {
        var conn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var handler = new MqttConnectionHandler(conn, sessions, trie);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions =
            [
                new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce),
                new TopicSubscription(TopicFilter.Parse("sensors/humidity"), MqttQoS.AtMostOnce)
            ]
        });

        await handler.HandlePacketAsync(new UnsubscribePacket
        {
            PacketId = PacketId.Parse(2),
            Filters = [TopicFilter.Parse("sensors/temp")]
        });

        trie.SubscriptionCount.Should().Be(1);
        trie.Match(TopicName.Parse("sensors/temp")).Should().BeEmpty();
        trie.Match(TopicName.Parse("sensors/humidity")).Should().ContainSingle();

        conn.SentPackets[2].Should().BeEquivalentTo(new UnsubAckPacket
        {
            PacketId = PacketId.Parse(2)
        });
    }

    [Fact]
    public async Task HandlePacket_UnsubscribeNonExistentFilter_StillSendsUnsubAck()
    {
        var conn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var handler = new MqttConnectionHandler(conn, sessions, trie);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await handler.HandlePacketAsync(new UnsubscribePacket
        {
            PacketId = PacketId.Parse(99),
            Filters = [TopicFilter.Parse("not/subscribed")]
        });

        trie.SubscriptionCount.Should().Be(0);
        conn.SentPackets[1].Should().BeEquivalentTo(new UnsubAckPacket
        {
            PacketId = PacketId.Parse(99)
        });
    }

    [Fact]
    public async Task HandlePacket_PublishQoS0_DeliversToMatchingSubscribers()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn1 = new FakeClientConnection();
        var subConn2 = new FakeClientConnection();
        var otherConn = new FakeClientConnection();

        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler1 = new MqttConnectionHandler(subConn1, sessions, trie);
        var subHandler2 = new MqttConnectionHandler(subConn2, sessions, trie);
        var otherHandler = new MqttConnectionHandler(otherConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler1.HandlePacketAsync(new ConnectPacket { ClientId = "sub-1" });
        await subHandler2.HandlePacketAsync(new ConnectPacket { ClientId = "sub-2" });
        await otherHandler.HandlePacketAsync(new ConnectPacket { ClientId = "other" });

        await subHandler1.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/+/temp"), MqttQoS.AtMostOnce)]
        });
        await subHandler2.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/#"), MqttQoS.AtMostOnce)]
        });
        await otherHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("actuators/#"), MqttQoS.AtMostOnce)]
        });

        byte[] payload = "23.5"u8.ToArray();
        await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS0(TopicName.Parse("sensors/room1/temp"), payload));

        subConn1.SentPackets.Should().HaveCount(3);
        subConn1.SentPackets[2].Should().BeEquivalentTo(PublishPacket.CreateQoS0(TopicName.Parse("sensors/room1/temp"), payload));

        subConn2.SentPackets.Should().HaveCount(3);
        subConn2.SentPackets[2].Should().BeEquivalentTo(PublishPacket.CreateQoS0(TopicName.Parse("sensors/room1/temp"), payload));

        otherConn.SentPackets.Should().HaveCount(2); // Only CONNACK + SUBACK
    }

    [Fact]
    public async Task HandlePacket_PublishQoS0WithRetain_ForwardsWithRetainFalse()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce)]
        });

        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS0(TopicName.Parse("sensors/temp"), "1"u8.ToArray(), retain: true));

        var delivered = subConn.SentPackets[2].Should().BeOfType<PublishPacket>().Subject;
        delivered.Retain.Should().BeFalse();
    }

    [Fact]
    public async Task HandlePacket_PublishQoS0_OverlappingSubscriptions_DeliversOncePerClient()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions =
            [
                new TopicSubscription(TopicFilter.Parse("a/+"), MqttQoS.AtMostOnce),
                new TopicSubscription(TopicFilter.Parse("a/b"), MqttQoS.AtMostOnce),
                new TopicSubscription(TopicFilter.Parse("#"), MqttQoS.AtMostOnce)
            ]
        });

        await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS0(TopicName.Parse("a/b"), "hi"u8.ToArray()));

        subConn.SentPackets.OfType<PublishPacket>().Should().ContainSingle();
    }

    [Fact]
    public async Task HandlePacket_PublishQoS0_SystemTopic_DoesNotMatchWildcardSubscribers()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("#"), MqttQoS.AtMostOnce)]
        });

        await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS0(TopicName.Parse("$SYS/broker/clients"), "1"u8.ToArray()));

        subConn.SentPackets.OfType<PublishPacket>().Should().BeEmpty();
    }

    [Fact]
    public async Task HandlePacket_PublishQoS0_SubscriberDisconnectedBeforeSend_DoesNotThrow()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce)]
        });

        await subHandler.OnDisconnectedAsync();

        Func<Task> act = () => pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS0(TopicName.Parse("sensors/temp"), "1"u8.ToArray())).AsTask();

        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task HandlePacket_PublishQoS1_SendsPubAckToPublisherAndDeliversQoS1ToQoS1Subscriber()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtLeastOnce)]
        });

        byte[] payload = "25.0"u8.ToArray();
        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS1(TopicName.Parse("sensors/temp"), PacketId.Parse(10), payload));

        pubConn.SentPackets.OfType<PubAckPacket>()
            .Should().ContainSingle()
            .Which.PacketId.Should().Be(PacketId.Parse(10));

        PublishPacket delivered = subConn.SentPackets.OfType<PublishPacket>().Should().ContainSingle().Subject;
        delivered.QualityOfService.Should().Be(MqttQoS.AtLeastOnce);
        delivered.PacketId.Should().NotBeNull();
        delivered.Payload.Span.SequenceEqual(payload).Should().BeTrue();
        subHandler.Session!.InflightQoS1Count.Should().Be(1);
    }

    [Fact]
    public async Task HandlePacket_PublishQoS1_NoSubscribers_StillSendsPubAck()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var pubConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS1(TopicName.Parse("unused/topic"), PacketId.Parse(55), "x"u8.ToArray()));

        pubConn.SentPackets.OfType<PubAckPacket>()
            .Should().ContainSingle()
            .Which.PacketId.Should().Be(PacketId.Parse(55));
    }

    [Fact]
    public async Task HandlePacket_PublishQoS1_SubscriberGrantedQoS0_DeliversAtQoS0()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce)]
        });

        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS1(TopicName.Parse("sensors/temp"), PacketId.Parse(12), "25"u8.ToArray()));

        PublishPacket delivered = subConn.SentPackets.OfType<PublishPacket>().Should().ContainSingle().Subject;
        delivered.QualityOfService.Should().Be(MqttQoS.AtMostOnce);
        delivered.PacketId.Should().BeNull();
        subHandler.Session!.InflightQoS1Count.Should().Be(0);
    }

    [Fact]
    public async Task HandlePacket_PublishQoS0_SubscriberGrantedQoS1_DeliversAtQoS0()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtLeastOnce)]
        });

        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS0(TopicName.Parse("sensors/temp"), "25"u8.ToArray()));

        PublishPacket delivered = subConn.SentPackets.OfType<PublishPacket>().Should().ContainSingle().Subject;
        delivered.QualityOfService.Should().Be(MqttQoS.AtMostOnce);
        subHandler.Session!.InflightQoS1Count.Should().Be(0);
    }

    [Fact]
    public async Task HandlePacket_PubAck_RemovesInflightMessage()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtLeastOnce)]
        });

        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS1(TopicName.Parse("sensors/temp"), PacketId.Parse(10), "25"u8.ToArray()));

        PublishPacket delivered = subConn.SentPackets.OfType<PublishPacket>().Single();
        await subHandler.HandlePacketAsync(new PubAckPacket { PacketId = delivered.PacketId!.Value });

        subHandler.Session!.InflightQoS1Count.Should().Be(0);
    }

    [Fact]
    public async Task ResendDueQoS1Async_ResendsUnackedPacketWithDupTrue()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var time = new FakeTimeProvider(start);
        var sessions = new SessionManager(time);
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtLeastOnce)]
        });

        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS1(TopicName.Parse("sensors/temp"), PacketId.Parse(10), "25"u8.ToArray()));

        await subHandler.ResendDueQoS1Async(
            start.UtcDateTime.AddSeconds(6),
            TimeSpan.FromSeconds(5),
            maxRetries: 3);

        List<PublishPacket> sent = subConn.SentPackets.OfType<PublishPacket>().ToList();
        sent.Should().HaveCount(2);
        sent[0].Duplicate.Should().BeFalse();
        sent[1].Duplicate.Should().BeTrue();
        sent[1].PacketId.Should().Be(sent[0].PacketId);
    }

    [Fact]
    public void Constructor_AndHandlePacket_ValidateNullArguments()
    {
        Action nullConn = () => _ = new MqttConnectionHandler(null!, new SessionManager());
        Action nullMgr = () => _ = new MqttConnectionHandler(new FakeClientConnection(), null!);
        var handler = new MqttConnectionHandler(new FakeClientConnection(), new SessionManager());
        Func<Task> nullPacket = () => handler.HandlePacketAsync(null!).AsTask();

        nullConn.Should().Throw<ArgumentNullException>();
        nullMgr.Should().Throw<ArgumentNullException>();
        nullPacket.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task HandlePacket_PublishQoS0_FirstSubscriberDisconnected_StillDeliversToSecond()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn1 = new FakeClientConnection();
        var subConn2 = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler1 = new MqttConnectionHandler(subConn1, sessions, trie);
        var subHandler2 = new MqttConnectionHandler(subConn2, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler1.HandlePacketAsync(new ConnectPacket { ClientId = "sub-1" });
        await subHandler2.HandlePacketAsync(new ConnectPacket { ClientId = "sub-2" });

        await subHandler1.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce)]
        });
        await subHandler2.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtMostOnce)]
        });

        // Remove sub-1 from SessionManager directly while leaving trie entry to simulate race.
        sessions.RemoveSession("sub-1", subHandler1.Session!);

        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS0(TopicName.Parse("sensors/temp"), "1"u8.ToArray()));

        subConn2.SentPackets.OfType<PublishPacket>().Should().ContainSingle();
    }

    [Fact]
    public async Task HandlePacket_PublishQoS1_WithRetain_ForwardsWithRetainFalse()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var pubConn = new FakeClientConnection();
        var subConn = new FakeClientConnection();
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);

        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.AtLeastOnce)]
        });

        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS1(TopicName.Parse("sensors/temp"), PacketId.Parse(3), "9"u8.ToArray(), retain: true));

        PublishPacket delivered = subConn.SentPackets.OfType<PublishPacket>().Should().ContainSingle().Subject;
        delivered.Retain.Should().BeFalse();
        delivered.QualityOfService.Should().Be(MqttQoS.AtLeastOnce);
    }

    [Fact]
    public async Task HandlePacket_Subscribe_QoS2Request_StoresAtLeastOnceInTrie()
    {
        var conn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var handler = new MqttConnectionHandler(conn, sessions, trie);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("sensors/temp"), MqttQoS.ExactlyOnce)]
        });

        trie.Match(TopicName.Parse("sensors/temp"))
            .Should().ContainSingle()
            .Which.Should().Be(new TopicMatch(handler.Session!.Id, MqttQoS.AtLeastOnce));
    }

    [Fact]
    public async Task HandlePacket_Publish_WhenOneSubscriberSendThrows_StillDeliversToOtherSubscribers()
    {
        var failingConn = new FakeClientConnection { ThrowOnPublish = true };
        var healthyConn = new FakeClientConnection();
        var pubConn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var failingHandler = new MqttConnectionHandler(failingConn, sessions, trie);
        await failingHandler.HandlePacketAsync(new ConnectPacket { ClientId = "a-failing" });
        await failingHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("alerts/test"), MqttQoS.AtMostOnce)]
        });

        var healthyHandler = new MqttConnectionHandler(healthyConn, sessions, trie);
        await healthyHandler.HandlePacketAsync(new ConnectPacket { ClientId = "z-healthy" });
        await healthyHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(2),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("alerts/test"), MqttQoS.AtMostOnce)]
        });

        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "publisher" });

        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS0(TopicName.Parse("alerts/test"), new byte[] { 1, 2, 3 }));

        healthyConn.SentPackets.OfType<PublishPacket>().Should().ContainSingle();
    }

    [Fact]
    public async Task HandlePacket_Publish_DoesNotForwardPublisherCancellationTokenToSubscribers()
    {
        var subConn = new FakeClientConnection();
        var pubConn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-1" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("alerts/ct"), MqttQoS.AtMostOnce)]
        });

        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub-1" });

        using var pubCts = new CancellationTokenSource();
        pubCts.Cancel();

        await pubHandler.HandlePacketAsync(
            PublishPacket.CreateQoS0(TopicName.Parse("alerts/ct"), new byte[] { 1 }),
            pubCts.Token);

        subConn.LastSendCancellationToken.CanBeCanceled.Should().BeFalse();
    }

    [Theory]
    [InlineData("Disconnect")]
    [InlineData("DuplicateConnect")]
    [InlineData("ServerOnlyPacket")]
    [InlineData("UnsupportedProtocolLevel")]
    [InlineData("RejectedClientId")]
    [InlineData("NonConnectFirstPacket")]
    [InlineData("Takeover")]
    public async Task ClosedConnection_IgnoresSubsequentSubscribeAndPublish(string closeTrigger)
    {
        var conn = new FakeClientConnection();
        var otherConn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var handler = new MqttConnectionHandler(conn, sessions, trie);

        var otherHandler = new MqttConnectionHandler(otherConn, sessions, trie);
        await otherHandler.HandlePacketAsync(new ConnectPacket { ClientId = "observer" });
        await otherHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(99),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("y/t"), MqttQoS.AtMostOnce)]
        });
        int initialObserverPackets = otherConn.SentPackets.Count;

        switch (closeTrigger)
        {
            case "Disconnect":
                await handler.HandlePacketAsync(new ConnectPacket { ClientId = "c1" });
                await handler.HandlePacketAsync(DisconnectPacket.Instance);
                break;

            case "DuplicateConnect":
                await handler.HandlePacketAsync(new ConnectPacket { ClientId = "c1" });
                await handler.HandlePacketAsync(new ConnectPacket { ClientId = "c1" });
                break;

            case "ServerOnlyPacket":
                await handler.HandlePacketAsync(new ConnectPacket { ClientId = "c1" });
                await handler.HandlePacketAsync(PingRespPacket.Instance);
                break;

            case "UnsupportedProtocolLevel":
                await handler.HandlePacketAsync(new ConnectPacket { ClientId = "c1", ProtocolLevel = 3 });
                break;

            case "RejectedClientId":
                await handler.HandlePacketAsync(new ConnectPacket { ClientId = string.Empty, CleanSession = false });
                break;

            case "NonConnectFirstPacket":
                await handler.HandlePacketAsync(PingReqPacket.Instance);
                break;

            case "Takeover":
                await handler.HandlePacketAsync(new ConnectPacket { ClientId = "c1" });
                var replacementHandler = new MqttConnectionHandler(new FakeClientConnection(), sessions, trie);
                await replacementHandler.HandlePacketAsync(new ConnectPacket { ClientId = "c1" });
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(closeTrigger), closeTrigger, null);
        }

        handler.IsClosed.Should().BeTrue();
        conn.IsClosed.Should().BeTrue();
        int sentBefore = conn.SentPackets.Count;

        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("z/t"), MqttQoS.AtMostOnce)]
        });
        await handler.HandlePacketAsync(PublishPacket.CreateQoS0(TopicName.Parse("y/t"), new byte[] { 1 }));

        conn.SentPackets.Count.Should().Be(sentBefore);
        trie.Match(TopicName.Parse("z/t")).Should().BeEmpty();
        otherConn.SentPackets.Count.Should().Be(initialObserverPackets);
    }

    [Fact]
    public async Task HandlePacket_UnsubscribeMultipleFilters_RemovesAll()
    {
        var conn = new FakeClientConnection();
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var handler = new MqttConnectionHandler(conn, sessions, trie);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "client-1" });
        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions =
            [
                new TopicSubscription(TopicFilter.Parse("a/1"), MqttQoS.AtMostOnce),
                new TopicSubscription(TopicFilter.Parse("a/2"), MqttQoS.AtMostOnce)
            ]
        });

        await handler.HandlePacketAsync(new UnsubscribePacket
        {
            PacketId = PacketId.Parse(2),
            Filters = [TopicFilter.Parse("a/1"), TopicFilter.Parse("a/2")]
        });

        trie.SubscriptionCount.Should().Be(0);
    }

    [Fact]
    public async Task ResendDueQoS1Async_WhenNotConnectedOrNotDue_DoesNotSend()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var time = new FakeTimeProvider(start);
        var sessions = new SessionManager(time);
        using var trie = new TopicTrie();

        var conn = new FakeClientConnection();
        var handler = new MqttConnectionHandler(conn, sessions, trie);

        // Before CONNECT
        await handler.ResendDueQoS1Async(start.UtcDateTime.AddMinutes(1), TimeSpan.FromSeconds(5), 3);
        conn.SentPackets.Should().BeEmpty();

        // Connected, not due yet
        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        handler.Session!.TrackQoS1Publish(TopicName.Parse("a/b"), "1"u8.ToArray());
        await handler.ResendDueQoS1Async(start.UtcDateTime.AddSeconds(1), TimeSpan.FromSeconds(5), 3);
        conn.SentPackets.Should().ContainSingle().Which.Should().BeOfType<ConnAckPacket>();

        // After DISCONNECT
        await handler.HandlePacketAsync(DisconnectPacket.Instance);
        await handler.ResendDueQoS1Async(start.UtcDateTime.AddMinutes(1), TimeSpan.FromSeconds(5), 3);
        conn.SentPackets.Should().ContainSingle();
    }

    [Fact]
    public async Task CleanSessionFalse_KeepsSubscriptionsAcrossDisconnectAndResumesWithSessionPresent()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var subConn1 = new FakeClientConnection();
        var sub1 = new MqttConnectionHandler(subConn1, sessions, trie);
        await sub1.HandlePacketAsync(new ConnectPacket { ClientId = "persist-sub", CleanSession = false });
        subConn1.SentPackets[0].Should().BeEquivalentTo(new ConnAckPacket
        {
            SessionPresent = false,
            ReturnCode = ConnectReturnCode.Accepted
        });
        await sub1.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("home/temp"), MqttQoS.AtLeastOnce)]
        });

        await sub1.HandlePacketAsync(DisconnectPacket.Instance);
        await sub1.OnDisconnectedAsync();
        trie.SubscriptionCount.Should().Be(1);

        var subConn2 = new FakeClientConnection();
        var sub2 = new MqttConnectionHandler(subConn2, sessions, trie);
        await sub2.HandlePacketAsync(new ConnectPacket { ClientId = "persist-sub", CleanSession = false });
        subConn2.SentPackets[0].Should().BeEquivalentTo(new ConnAckPacket
        {
            SessionPresent = true,
            ReturnCode = ConnectReturnCode.Accepted
        });

        var pub = new MqttConnectionHandler(new FakeClientConnection(), sessions, trie);
        await pub.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await pub.HandlePacketAsync(PublishPacket.CreateQoS0(TopicName.Parse("home/temp"), "22C"u8.ToArray()));

        subConn2.SentPackets.OfType<PublishPacket>().Should().ContainSingle()
            .Which.Topic.Value.Should().Be("home/temp");
    }

    [Fact]
    public async Task CleanSessionFalse_QueuesOfflineQoS1ButDropsQoS0_AndDeliversOnReconnect()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var sub1 = new MqttConnectionHandler(new FakeClientConnection(), sessions, trie);
        await sub1.HandlePacketAsync(new ConnectPacket { ClientId = "offline-sub", CleanSession = false });
        await sub1.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("events/#"), MqttQoS.AtLeastOnce)]
        });
        await sub1.HandlePacketAsync(DisconnectPacket.Instance);
        await sub1.OnDisconnectedAsync();

        var pubConn = new FakeClientConnection();
        var pub = new MqttConnectionHandler(pubConn, sessions, trie);
        await pub.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await pub.HandlePacketAsync(PublishPacket.CreateQoS0(TopicName.Parse("events/q0"), "drop"u8.ToArray()));
        await pub.HandlePacketAsync(PublishPacket.CreateQoS1(TopicName.Parse("events/q1"), PacketId.Parse(10), "keep-1"u8.ToArray()));
        await pub.HandlePacketAsync(PublishPacket.CreateQoS1(TopicName.Parse("events/q1"), PacketId.Parse(11), "keep-2"u8.ToArray()));

        var subConn2 = new FakeClientConnection();
        var sub2 = new MqttConnectionHandler(subConn2, sessions, trie);
        await sub2.HandlePacketAsync(new ConnectPacket { ClientId = "offline-sub", CleanSession = false });

        subConn2.SentPackets[0].Should().BeEquivalentTo(new ConnAckPacket
        {
            SessionPresent = true,
            ReturnCode = ConnectReturnCode.Accepted
        });
        List<PublishPacket> delivered = subConn2.SentPackets.OfType<PublishPacket>().ToList();
        delivered.Should().HaveCount(2);
        delivered[0].QualityOfService.Should().Be(MqttQoS.AtLeastOnce);
        delivered[0].Duplicate.Should().BeFalse();
        System.Text.Encoding.UTF8.GetString(delivered[0].Payload.Span).Should().Be("keep-1");
        System.Text.Encoding.UTF8.GetString(delivered[1].Payload.Span).Should().Be("keep-2");

        // PUBACK clears inflight tracking.
        await sub2.HandlePacketAsync(new PubAckPacket { PacketId = delivered[0].PacketId!.Value });
        await sub2.HandlePacketAsync(new PubAckPacket { PacketId = delivered[1].PacketId!.Value });
        sub2.Session!.InflightQoS1Count.Should().Be(0);
    }

    [Fact]
    public async Task CleanSessionFalse_UnackedQoS1_IsRedeliveredWithDupOnReconnect()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var subConn1 = new FakeClientConnection();
        var sub1 = new MqttConnectionHandler(subConn1, sessions, trie);
        await sub1.HandlePacketAsync(new ConnectPacket { ClientId = "dup-sub", CleanSession = false });
        await sub1.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("alerts/t"), MqttQoS.AtLeastOnce)]
        });

        var pub = new MqttConnectionHandler(new FakeClientConnection(), sessions, trie);
        await pub.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await pub.HandlePacketAsync(PublishPacket.CreateQoS1(TopicName.Parse("alerts/t"), PacketId.Parse(1), "fire"u8.ToArray()));

        PublishPacket initial = subConn1.SentPackets.OfType<PublishPacket>().Should().ContainSingle().Which;
        initial.Duplicate.Should().BeFalse();

        // Client drops connection without sending PUBACK.
        await sub1.OnDisconnectedAsync();

        var subConn2 = new FakeClientConnection();
        var sub2 = new MqttConnectionHandler(subConn2, sessions, trie);
        await sub2.HandlePacketAsync(new ConnectPacket { ClientId = "dup-sub", CleanSession = false });

        PublishPacket redelivered = subConn2.SentPackets.OfType<PublishPacket>().Should().ContainSingle().Which;
        redelivered.PacketId.Should().Be(initial.PacketId);
        redelivered.Duplicate.Should().BeTrue();
        System.Text.Encoding.UTF8.GetString(redelivered.Payload.Span).Should().Be("fire");
    }

    [Fact]
    public async Task CleanSessionTrue_AfterOfflineCleanSessionFalse_DiscardsSubscriptionsAndOfflineQueue()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var sub1 = new MqttConnectionHandler(new FakeClientConnection(), sessions, trie);
        await sub1.HandlePacketAsync(new ConnectPacket { ClientId = "discard-sub", CleanSession = false });
        await sub1.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("old/topic"), MqttQoS.AtLeastOnce)]
        });
        await sub1.HandlePacketAsync(DisconnectPacket.Instance);
        await sub1.OnDisconnectedAsync();

        var pub = new MqttConnectionHandler(new FakeClientConnection(), sessions, trie);
        await pub.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await pub.HandlePacketAsync(PublishPacket.CreateQoS1(TopicName.Parse("old/topic"), PacketId.Parse(1), "stale"u8.ToArray()));

        var subConn2 = new FakeClientConnection();
        var sub2 = new MqttConnectionHandler(subConn2, sessions, trie);
        await sub2.HandlePacketAsync(new ConnectPacket { ClientId = "discard-sub", CleanSession = true });

        subConn2.SentPackets.Should().ContainSingle().Which.Should().BeEquivalentTo(new ConnAckPacket
        {
            SessionPresent = false,
            ReturnCode = ConnectReturnCode.Accepted
        });
        trie.SubscriptionCount.Should().Be(0);
    }

    [Fact]
    public async Task CleanSessionFalse_ConcurrentDisconnectReconnectAndPublish_PreservesSubscriptionAndDelivers()
    {
        const int iterations = 200;
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        for (int i = 0; i < iterations; i++)
        {
            string clientId = $"cs-race-{i}";
            string topic = $"cs/race/{i}";

            var oldConn = new FakeClientConnection();
            var oldHandler = new MqttConnectionHandler(oldConn, sessions, trie);
            await oldHandler.HandlePacketAsync(new ConnectPacket { ClientId = clientId, CleanSession = false });
            await oldHandler.HandlePacketAsync(new SubscribePacket
            {
                PacketId = PacketId.Parse(1),
                Subscriptions = [new TopicSubscription(TopicFilter.Parse(topic), MqttQoS.AtLeastOnce)]
            });

            var newConn = new FakeClientConnection();
            var newHandler = new MqttConnectionHandler(newConn, sessions, trie);

            bool go = false;
            var tDisconnect = Task.Run(async () =>
            {
                SpinWait.SpinUntil(() => Volatile.Read(ref go));
                await oldHandler.OnDisconnectedAsync();
            });
            var tReconnect = Task.Run(async () =>
            {
                SpinWait.SpinUntil(() => Volatile.Read(ref go));
                await newHandler.HandlePacketAsync(new ConnectPacket { ClientId = clientId, CleanSession = false });
            });

            Volatile.Write(ref go, true);
            await Task.WhenAll(tDisconnect, tReconnect);

            var pub = new MqttConnectionHandler(new FakeClientConnection(), sessions, trie);
            await pub.HandlePacketAsync(new ConnectPacket { ClientId = $"cs-pub-{i}" });
            await pub.HandlePacketAsync(PublishPacket.CreateQoS1(TopicName.Parse(topic), PacketId.Parse(1), "ok"u8.ToArray()));

            newConn.SentPackets.OfType<PublishPacket>().Should().ContainSingle();

            var cleanup = new MqttConnectionHandler(new FakeClientConnection(), sessions, trie);
            await cleanup.HandlePacketAsync(new ConnectPacket { ClientId = clientId, CleanSession = true });
            await cleanup.OnDisconnectedAsync();
        }
    }

    [Fact]
    public async Task HandleSubscribe_RetainedQoS1_WhenPacketIdsExhausted_ClosesConnectionGracefully()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();
        TopicName topic = TopicName.Parse("retained/full");
        retained.Set(topic, "value"u8.ToArray(), MqttQoS.AtLeastOnce);

        var conn = new FakeClientConnection("sub");
        var handler = new MqttConnectionHandler(conn, sessions, trie, retainedStore: retained);
        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "sub-full" });

        for (int i = 0; i < ushort.MaxValue; i++)
        {
            handler.Session!.TryTrackQoS1Publish(topic, ReadOnlyMemory<byte>.Empty, out _).Should().BeTrue();
        }

        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("retained/full"), MqttQoS.AtLeastOnce)]
        });

        handler.IsClosed.Should().BeTrue();
        conn.IsClosed.Should().BeTrue();
    }

    [Fact]
    public async Task HandlePublish_ExpiredOfflineSubscriber_PurgesOfflineSessionAndTrieSubscription()
    {
        var clock = new FakeTimeProvider(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
        var sessions = new SessionManager(clock, offlineSessionExpiry: TimeSpan.FromSeconds(10));
        using var trie = new TopicTrie();

        var subConn = new FakeClientConnection("sub");
        var subHandler = new MqttConnectionHandler(subConn, sessions, trie);
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "expiring-sub", CleanSession = false });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("alerts/temp"), MqttQoS.AtLeastOnce)]
        });
        await subHandler.OnDisconnectedAsync();

        sessions.StoredSessionCount.Should().Be(1);
        trie.SubscriptionCount.Should().Be(1);

        clock.Advance(TimeSpan.FromSeconds(11));

        var pubConn = new FakeClientConnection("pub");
        var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub-1" });
        await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS1(
            TopicName.Parse("alerts/temp"),
            PacketId.Parse(1),
            "late-message"u8.ToArray()));

        sessions.StoredSessionCount.Should().Be(0);
        trie.SubscriptionCount.Should().Be(0);
    }

    [Fact]
    public void Dispose_DisposesOnlyInternallyOwnedResources_AndLeavesCallerResourcesIntact()
    {
        var sessions = new SessionManager();
        using var sharedTrie = new TopicTrie();
        using var sharedRetained = new RetainedMessageStore();

        var handlerWithShared = new MqttConnectionHandler(
            new FakeClientConnection(),
            sessions,
            sharedTrie,
            retainedStore: sharedRetained);
        handlerWithShared.Dispose();
        handlerWithShared.Dispose();

        // Caller-provided instances must remain usable after handler disposal.
        sharedTrie.Subscribe(SessionId.New("c1"), TopicFilter.Parse("a/b"), MqttQoS.AtMostOnce);
        sharedTrie.SubscriptionCount.Should().Be(1);
        sharedRetained.Set(TopicName.Parse("a/b"), "ok"u8.ToArray(), MqttQoS.AtMostOnce);
        sharedRetained.Count.Should().Be(1);

        var handlerWithOwned = new MqttConnectionHandler(new FakeClientConnection(), sessions);
        handlerWithOwned.Dispose();
        handlerWithOwned.Dispose();
    }

    [Fact]
    public async Task HandlePublish_RenewsSessionKeepAliveActivity()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(start);
        var sessions = new SessionManager(clock);
        using var trie = new TopicTrie();
        var conn = new FakeClientConnection("pub");
        using var handler = new MqttConnectionHandler(conn, sessions, trie);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "ka-pub", KeepAliveSeconds = 10 });
        handler.Session!.LastActivityUtc.Should().Be(start.UtcDateTime);

        clock.Advance(TimeSpan.FromSeconds(7));
        await handler.HandlePacketAsync(PublishPacket.CreateQoS0(TopicName.Parse("ka/ping"), "hi"u8.ToArray()));

        handler.Session.LastActivityUtc.Should().Be(start.UtcDateTime.AddSeconds(7));
    }

    [Fact]
    public async Task HandleSubscribe_RepeatedSameFilter_ReturnsSuccessSubAckEachTime()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var conn = new FakeClientConnection("sub");
        using var handler = new MqttConnectionHandler(conn, sessions, trie);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "resub-client" });
        conn.SentPackets.Clear();

        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("home/temp"), MqttQoS.AtMostOnce)]
        });

        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(2),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("home/temp"), MqttQoS.AtLeastOnce)]
        });

        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(3),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("home/temp"), MqttQoS.AtLeastOnce)]
        });

        var subAcks = conn.SentPackets.OfType<SubAckPacket>().ToList();
        subAcks.Should().HaveCount(3);
        subAcks[0].ReturnCodes.Should().Equal(SubscribeReturnCode.SuccessQoS0);
        subAcks[1].ReturnCodes.Should().Equal(SubscribeReturnCode.SuccessQoS1);
        subAcks[2].ReturnCodes.Should().Equal(SubscribeReturnCode.SuccessQoS1);
        trie.SubscriptionCount.Should().Be(1);
    }

    [Fact]
    public async Task HandlePublish_SubscribedPublisher_ReceivesOwnPublishedMessage()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var conn = new FakeClientConnection("self");
        using var handler = new MqttConnectionHandler(conn, sessions, trie);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "self-echo" });
        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("self/echo"), MqttQoS.AtMostOnce)]
        });
        conn.SentPackets.Clear();

        await handler.HandlePacketAsync(PublishPacket.CreateQoS0(TopicName.Parse("self/echo"), "hello-self"u8.ToArray()));

        PublishPacket delivered = conn.SentPackets.Should().ContainSingle()
            .Which.Should().BeOfType<PublishPacket>().Subject;
        delivered.Topic.Value.Should().Be("self/echo");
        delivered.Payload.ToArray().Should().Equal("hello-self"u8.ToArray());
    }

    [Fact]
    public async Task HandleSubscribe_ExceedsDepthOrPerClientQuota_ReturnsFailureWithoutAllocatingTrieNodes()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        var options = new NottMQ.Core.Configuration.BrokerOptions
        {
            MaxTopicFilterLevels = 3,
            MaxSubscriptionsPerClient = 2
        };
        var conn = new FakeClientConnection("sub");
        using var handler = new MqttConnectionHandler(conn, sessions, trie, options);

        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "quota-sub" });
        conn.SentPackets.Clear();

        await handler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions =
            [
                new TopicSubscription(TopicFilter.Parse("a/b/c/d"), MqttQoS.AtMostOnce), // 4 levels > 3 -> Failure
                new TopicSubscription(TopicFilter.Parse("ok/1"), MqttQoS.AtMostOnce),    // 1 of 2 -> Success
                new TopicSubscription(TopicFilter.Parse("ok/2"), MqttQoS.AtLeastOnce),   // 2 of 2 -> Success
                new TopicSubscription(TopicFilter.Parse("ok/3"), MqttQoS.AtMostOnce),    // 3 of 2 -> Failure
                new TopicSubscription(TopicFilter.Parse("ok/1"), MqttQoS.AtLeastOnce)    // Update existing -> Success
            ]
        });

        SubAckPacket subAck = conn.SentPackets.Should().ContainSingle()
            .Which.Should().BeOfType<SubAckPacket>().Subject;
        subAck.ReturnCodes.Should().Equal(
            SubscribeReturnCode.Failure,
            SubscribeReturnCode.SuccessQoS0,
            SubscribeReturnCode.SuccessQoS1,
            SubscribeReturnCode.Failure,
            SubscribeReturnCode.SuccessQoS1);
        trie.SubscriptionCount.Should().Be(2);
    }

    [Fact]
    public void SessionId_And_BrokerOptions_Defaults_AreValid()
    {
        Action emptyId = () => SessionId.New("");
        emptyId.Should().Throw<ArgumentException>();

        var id = SessionId.New("client-42");
        id.ToString().Should().Be($"client-42 ({id.InstanceId:N})");

        var options = new NottMQ.Core.Configuration.BrokerOptions();
        options.MaxOutboundQueueBytes.Should().Be(16 * 1024 * 1024);
        options.MaxOfflineQueueBytes.Should().Be(16 * 1024 * 1024);
    }

    [Fact]
    public async Task HandlePacket_NullPacket_ThrowsArgumentNullException()
    {
        var sessions = new SessionManager();
        var conn = new FakeClientConnection("null-pkt");
        using var handler = new MqttConnectionHandler(conn, sessions);

        Func<Task> act = () => handler.HandlePacketAsync(null!).AsTask();

        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task CloseReasons_ArePopulatedForAllProtocolClosePaths()
    {
        var sessions = new SessionManager();

        var c1 = new FakeClientConnection("c1");
        using var h1 = new MqttConnectionHandler(c1, sessions);
        await h1.HandlePacketAsync(PingReqPacket.Instance);
        c1.CloseReason.Should().NotBeNullOrEmpty();

        var c2 = new FakeClientConnection("c2");
        using var h2 = new MqttConnectionHandler(c2, sessions);
        await h2.HandlePacketAsync(new ConnectPacket { ClientId = "c2" });
        await h2.HandlePacketAsync(new ConnectPacket { ClientId = "c2" });
        c2.CloseReason.Should().NotBeNullOrEmpty();

        var c3 = new FakeClientConnection("c3");
        using var h3 = new MqttConnectionHandler(c3, sessions);
        await h3.HandlePacketAsync(new ConnectPacket { ClientId = "c3" });
        await h3.HandlePacketAsync(DisconnectPacket.Instance);
        c3.CloseReason.Should().NotBeNullOrEmpty();

        var c4 = new FakeClientConnection("c4");
        using var h4 = new MqttConnectionHandler(c4, sessions);
        await h4.HandlePacketAsync(new ConnectPacket { ClientId = "c4" });
        await h4.HandlePacketAsync(new ConnAckPacket { ReturnCode = ConnectReturnCode.Accepted });
        c4.CloseReason.Should().NotBeNullOrEmpty();

        var c5 = new FakeClientConnection("c5");
        using var h5 = new MqttConnectionHandler(c5, sessions);
        await h5.HandlePacketAsync(new ConnectPacket { ClientId = "c5", ProtocolLevel = 3 });
        c5.CloseReason.Should().NotBeNullOrEmpty();

        var c6 = new FakeClientConnection("c6");
        using var h6 = new MqttConnectionHandler(c6, sessions);
        await h6.HandlePacketAsync(new ConnectPacket { ClientId = "", CleanSession = false });
        c6.CloseReason.Should().NotBeNullOrEmpty();
    }

    [Fact]
    public async Task HandshakeRejection_MarksHandlerClosedBeforeSendingConnAck()
    {
        var sessions = new SessionManager();

        var c1 = new FakeClientConnection("bad-ver") { ThrowOnSend = true };
        using var h1 = new MqttConnectionHandler(c1, sessions);
        Func<Task> act1 = () => h1.HandlePacketAsync(new ConnectPacket { ClientId = "v1", ProtocolLevel = 3 }).AsTask();
        await act1.Should().ThrowAsync<InvalidOperationException>();
        h1.IsClosed.Should().BeTrue();

        var c2 = new FakeClientConnection("rejected") { ThrowOnSend = true };
        using var h2 = new MqttConnectionHandler(c2, sessions);
        Func<Task> act2 = () => h2.HandlePacketAsync(new ConnectPacket { ClientId = "", CleanSession = false }).AsTask();
        await act2.Should().ThrowAsync<InvalidOperationException>();
        h2.IsClosed.Should().BeTrue();
    }

    [Fact]
    public async Task OnDisconnectedAsync_MarksHandlerClosed()
    {
        var sessions = new SessionManager();
        var conn = new FakeClientConnection("disc");
        using var handler = new MqttConnectionHandler(conn, sessions);
        await handler.HandlePacketAsync(new ConnectPacket { ClientId = "disc" });

        await handler.OnDisconnectedAsync();

        handler.IsClosed.Should().BeTrue();
    }

    [Fact]
    public async Task Dispose_WhenOwningTrieAndRetainedStore_DisposesBoth()
    {
        var sessions = new SessionManager();
        var conn1 = new FakeClientConnection("own1");
        var h1 = new MqttConnectionHandler(conn1, sessions);
        await h1.HandlePacketAsync(new ConnectPacket { ClientId = "own1" });
        h1.Dispose();

        Func<Task> useTrie = () => h1.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("a/b"), MqttQoS.AtMostOnce)]
        }).AsTask();
        await useTrie.Should().ThrowAsync<ObjectDisposedException>();

        var conn2 = new FakeClientConnection("own2");
        var h2 = new MqttConnectionHandler(conn2, sessions);
        await h2.HandlePacketAsync(new ConnectPacket { ClientId = "own2" });
        h2.Dispose();

        Func<Task> useRetained = () => h2.HandlePacketAsync(
            PublishPacket.CreateQoS0(TopicName.Parse("a/b"), "v"u8.ToArray(), retain: true)).AsTask();
        await useRetained.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task HandleSubscribe_ZeroLimitsDisabled_AndExactDepthAllowed_AndRejectedSkipsRetained()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();
        retained.Set(TopicName.Parse("a/b/c/d"), "retained"u8.ToArray(), MqttQoS.AtMostOnce);

        // Zero limits disable both checks
        var unlimitedOpts = new NottMQ.Core.Configuration.BrokerOptions
        {
            MaxTopicFilterLevels = 0,
            MaxSubscriptionsPerClient = 0
        };
        var conn1 = new FakeClientConnection("u1");
        using var h1 = new MqttConnectionHandler(conn1, sessions, trie, unlimitedOpts, retained);
        await h1.HandlePacketAsync(new ConnectPacket { ClientId = "u1" });
        conn1.SentPackets.Clear();
        await h1.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("a/b/c/d"), MqttQoS.AtMostOnce)]
        });
        conn1.SentPackets.OfType<SubAckPacket>().Single().ReturnCodes.Should().Equal(SubscribeReturnCode.SuccessQoS0);

        // Exact depth boundary allowed, over-depth rejected and does not deliver retained message
        var strictOpts = new NottMQ.Core.Configuration.BrokerOptions { MaxTopicFilterLevels = 3 };
        var conn2 = new FakeClientConnection("u2");
        using var h2 = new MqttConnectionHandler(conn2, sessions, trie, strictOpts, retained);
        await h2.HandlePacketAsync(new ConnectPacket { ClientId = "u2" });
        conn2.SentPackets.Clear();
        await h2.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(2),
            Subscriptions =
            [
                new TopicSubscription(TopicFilter.Parse("x/y/z"), MqttQoS.AtMostOnce),
                new TopicSubscription(TopicFilter.Parse("a/b/c/d"), MqttQoS.AtMostOnce)
            ]
        });
        conn2.SentPackets.OfType<SubAckPacket>().Single().ReturnCodes
            .Should().Equal(SubscribeReturnCode.SuccessQoS0, SubscribeReturnCode.Failure);
        conn2.SentPackets.OfType<PublishPacket>().Should().BeEmpty();
    }

    [Fact]
    public async Task SessionTakeover_CleanSessionTrue_ImmediatelyRemovesEvictedSubscriptions()
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();

        var conn1 = new FakeClientConnection("old");
        using var h1 = new MqttConnectionHandler(conn1, sessions, trie);
        await h1.HandlePacketAsync(new ConnectPacket { ClientId = "dup", CleanSession = true });
        await h1.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("evict/topic"), MqttQoS.AtMostOnce)]
        });
        trie.SubscriptionCount.Should().Be(1);

        var conn2 = new FakeClientConnection("new");
        using var h2 = new MqttConnectionHandler(conn2, sessions, trie);
        await h2.HandlePacketAsync(new ConnectPacket { ClientId = "dup", CleanSession = true });

        // Even before h1.OnDisconnectedAsync() runs, h1's subscriptions must already be removed.
        trie.SubscriptionCount.Should().Be(0);
    }

    [Fact]
    public async Task ResendDueQoS1_WhenClosedWithSessionStillSet_DoesNotSend()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var sessions = new SessionManager(timeProvider: clock);
        using var trie = new TopicTrie();

        var subConn = new FakeClientConnection("sub");
        using var subHandler = new MqttConnectionHandler(subConn, sessions, trie);
        await subHandler.HandlePacketAsync(new ConnectPacket { ClientId = "sub" });
        await subHandler.HandlePacketAsync(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("q1/t"), MqttQoS.AtLeastOnce)]
        });

        var pubConn = new FakeClientConnection("pub");
        using var pubHandler = new MqttConnectionHandler(pubConn, sessions, trie);
        await pubHandler.HandlePacketAsync(new ConnectPacket { ClientId = "pub" });
        await pubHandler.HandlePacketAsync(PublishPacket.CreateQoS1(TopicName.Parse("q1/t"), PacketId.Parse(1), "p"u8.ToArray()));
        subConn.SentPackets.Clear();

        // Close handler without calling OnDisconnectedAsync so Session is still non-null while _state == Closed
        await subHandler.CloseAsync("closing");
        subHandler.Session.Should().NotBeNull();

        await subHandler.ResendDueQoS1Async(
            clock.GetUtcNow().UtcDateTime.AddSeconds(30),
            TimeSpan.FromSeconds(5),
            maxRetries: 3);

        subConn.SentPackets.Should().BeEmpty();
    }
}
