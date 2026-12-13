using System.Buffers;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using FluentAssertions;
using MQTTnet;
using MQTTnet.Formatter;
using MQTTnet.Protocol;
using NottMQ.Core.Configuration;
using NottMQ.Protocol.Codecs;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;
using NottMQ.Server;

namespace NottMQ.Tests.Integration;

public class PubSubRoutingTests
{
    private static async Task<NottMQBroker> StartBrokerAsync()
    {
        var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0
        });
        await broker.StartAsync();
        return broker;
    }

    private static async Task<IMqttClient> ConnectClientAsync(int port, string clientId)
    {
        var factory = new MqttClientFactory();
        IMqttClient client = factory.CreateMqttClient();
        MqttClientOptions options = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId(clientId)
            .Build();

        await client.ConnectAsync(options);
        return client;
    }

    [Fact]
    public async Task Subscribe_QoS1Request_ReturnsSubAckGrantedQoS1()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient client = await ConnectClientAsync(broker.Port, "it-sub-1");

        MqttClientSubscribeResult result = await client.SubscribeAsync(
            "sensors/temperature",
            MqttQualityOfServiceLevel.AtLeastOnce);

        result.Items.Should().ContainSingle();
        result.Items.First().ResultCode.Should().Be(MqttClientSubscribeResultCode.GrantedQoS1);

        await client.DisconnectAsync();
    }

    [Fact]
    public async Task PublishQoS0_MatchingSubscriber_ReceivesTopicAndPayload()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient subscriber = await ConnectClientAsync(broker.Port, "it-sub-2");
        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-pub-2");

        var received = new TaskCompletionSource<(string Topic, string Payload, bool Retain)>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        subscriber.ApplicationMessageReceivedAsync += args =>
        {
            string payload = Encoding.UTF8.GetString(args.ApplicationMessage.Payload);
            received.TrySetResult((args.ApplicationMessage.Topic, payload, args.ApplicationMessage.Retain));
            return Task.CompletedTask;
        };

        await subscriber.SubscribeAsync("sensors/room1/temp", MqttQualityOfServiceLevel.AtMostOnce);

        MqttApplicationMessage message = new MqttApplicationMessageBuilder()
            .WithTopic("sensors/room1/temp")
            .WithPayload("22.4")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtMostOnce)
            .WithRetainFlag(true)
            .Build();

        await publisher.PublishAsync(message);

        (string topic, string payload, bool retain) = await received.Task.WaitAsync(TimeSpan.FromSeconds(5));
        topic.Should().Be("sensors/room1/temp");
        payload.Should().Be("22.4");
        retain.Should().BeFalse();

        await subscriber.DisconnectAsync();
        await publisher.DisconnectAsync();
    }

    [Fact]
    public async Task PublishQoS0_WildcardSubscriptions_RoutesPlusAndHashCorrectly()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient plusSub = await ConnectClientAsync(broker.Port, "it-sub-plus");
        using IMqttClient hashSub = await ConnectClientAsync(broker.Port, "it-sub-hash");
        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-pub-3");

        var plusTopics = new ConcurrentQueue<string>();
        var hashTopics = new ConcurrentQueue<string>();
        var plusDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hashDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        plusSub.ApplicationMessageReceivedAsync += args =>
        {
            plusTopics.Enqueue(args.ApplicationMessage.Topic);
            if (plusTopics.Count == 1) plusDone.TrySetResult();
            return Task.CompletedTask;
        };

        hashSub.ApplicationMessageReceivedAsync += args =>
        {
            hashTopics.Enqueue(args.ApplicationMessage.Topic);
            if (hashTopics.Count == 2) hashDone.TrySetResult();
            return Task.CompletedTask;
        };

        await plusSub.SubscribeAsync("home/+/temp", MqttQualityOfServiceLevel.AtMostOnce);
        await hashSub.SubscribeAsync("home/#", MqttQualityOfServiceLevel.AtMostOnce);

        await publisher.PublishStringAsync("home/kitchen/temp", "21", MqttQualityOfServiceLevel.AtMostOnce);
        await publisher.PublishStringAsync("home/kitchen/lights/main", "on", MqttQualityOfServiceLevel.AtMostOnce);

        await Task.WhenAll(
            plusDone.Task.WaitAsync(TimeSpan.FromSeconds(5)),
            hashDone.Task.WaitAsync(TimeSpan.FromSeconds(5)));

        // Give a brief moment to ensure no extra messages arrive on plusSub.
        await Task.Delay(100);

        plusTopics.Should().Equal("home/kitchen/temp");
        hashTopics.Should().BeEquivalentTo(["home/kitchen/temp", "home/kitchen/lights/main"]);

        await plusSub.DisconnectAsync();
        await hashSub.DisconnectAsync();
        await publisher.DisconnectAsync();
    }

    [Fact]
    public async Task PublishQoS0_SystemTopic_DoesNotMatchRootWildcards()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient wildcardSub = await ConnectClientAsync(broker.Port, "it-sub-sys");
        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-pub-sys");

        var received = new ConcurrentQueue<string>();
        var sentinel = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        wildcardSub.ApplicationMessageReceivedAsync += args =>
        {
            received.Enqueue(args.ApplicationMessage.Topic);
            if (args.ApplicationMessage.Topic == "normal/topic")
            {
                sentinel.TrySetResult();
            }
            return Task.CompletedTask;
        };

        await wildcardSub.SubscribeAsync("#", MqttQualityOfServiceLevel.AtMostOnce);

        await publisher.PublishStringAsync("$SYS/broker/uptime", "10", MqttQualityOfServiceLevel.AtMostOnce);
        await publisher.PublishStringAsync("normal/topic", "ok", MqttQualityOfServiceLevel.AtMostOnce);

        await sentinel.Task.WaitAsync(TimeSpan.FromSeconds(5));

        received.Should().Equal("normal/topic");

        await wildcardSub.DisconnectAsync();
        await publisher.DisconnectAsync();
    }

    [Fact]
    public async Task PublishQoS0_OverlappingSubscriptions_ClientReceivesSingleMessage()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient subscriber = await ConnectClientAsync(broker.Port, "it-sub-overlap");
        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-pub-overlap");

        int count = 0;
        var firstReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        subscriber.ApplicationMessageReceivedAsync += _ =>
        {
            if (Interlocked.Increment(ref count) == 1)
            {
                firstReceived.TrySetResult();
            }
            return Task.CompletedTask;
        };

        await subscriber.SubscribeAsync(new MqttClientSubscribeOptionsBuilder()
            .WithTopicFilter("a/+", MqttQualityOfServiceLevel.AtMostOnce)
            .WithTopicFilter("a/b", MqttQualityOfServiceLevel.AtMostOnce)
            .WithTopicFilter("#", MqttQualityOfServiceLevel.AtMostOnce)
            .Build());

        await publisher.PublishStringAsync("a/b", "payload", MqttQualityOfServiceLevel.AtMostOnce);

        await firstReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(150);

        Volatile.Read(ref count).Should().Be(1);

        await subscriber.DisconnectAsync();
        await publisher.DisconnectAsync();
    }

    [Fact]
    public async Task Unsubscribe_StopsSubsequentDeliveries()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient subscriber = await ConnectClientAsync(broker.Port, "it-sub-unsub");
        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-pub-unsub");

        var received = new ConcurrentQueue<string>();
        var firstReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        subscriber.ApplicationMessageReceivedAsync += args =>
        {
            received.Enqueue(Encoding.UTF8.GetString(args.ApplicationMessage.Payload));
            if (received.Count == 1)
            {
                firstReceived.TrySetResult();
            }
            return Task.CompletedTask;
        };

        await subscriber.SubscribeAsync("events/status", MqttQualityOfServiceLevel.AtMostOnce);
        await publisher.PublishStringAsync("events/status", "before", MqttQualityOfServiceLevel.AtMostOnce);
        await firstReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await subscriber.UnsubscribeAsync("events/status");
        await publisher.PublishStringAsync("events/status", "after", MqttQualityOfServiceLevel.AtMostOnce);
        await Task.Delay(150);

        received.Should().Equal("before");

        await subscriber.DisconnectAsync();
        await publisher.DisconnectAsync();
    }

    [Fact]
    public async Task Disconnect_CleansUpSubscriptionsForDisconnectedClient()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient subscriber = await ConnectClientAsync(broker.Port, "it-sub-cleanup");
        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-pub-cleanup");

        await subscriber.SubscribeAsync("devices/+/state", MqttQualityOfServiceLevel.AtMostOnce);
        broker.TopicTrie.SubscriptionCount.Should().Be(1);

        await subscriber.DisconnectAsync();

        // Wait briefly for server-side disconnect cleanup to complete.
        DateTime deadline = DateTime.UtcNow.AddSeconds(5);
        while (broker.TopicTrie.SubscriptionCount > 0 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(25);
        }

        broker.TopicTrie.SubscriptionCount.Should().Be(0);

        await publisher.PublishStringAsync("devices/dev1/state", "online", MqttQualityOfServiceLevel.AtMostOnce);
        await publisher.DisconnectAsync();
    }

    [Fact]
    public async Task SlowSubscriber_DoesNotStallPublisherOrHealthySubscriber()
    {
        var options = new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            MaxOutboundQueueBytes = 4 * 1024 * 1024
        };
        await using var broker = new NottMQBroker(options);
        await broker.StartAsync();

        // Raw TCP subscriber that connects, subscribes, and then never reads from its socket.
        using var slowTcp = new TcpClient { ReceiveBufferSize = 4096 };
        await slowTcp.ConnectAsync("127.0.0.1", broker.Port);
        await using NetworkStream slowStream = slowTcp.GetStream();

        await SendPacketAsync(slowStream, new ConnectPacket { ClientId = "it-slow-sub", KeepAliveSeconds = 0 });
        await SendPacketAsync(slowStream, new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("bulk/stream"), MqttQoS.AtMostOnce)]
        });

        // Wait until subscription is registered before publishing.
        DateTime subDeadline = DateTime.UtcNow.AddSeconds(5);
        while (broker.TopicTrie.SubscriptionCount < 1 && DateTime.UtcNow < subDeadline)
        {
            await Task.Delay(10);
        }

        using IMqttClient healthySub = await ConnectClientAsync(broker.Port, "it-healthy-sub");
        int healthyReceived = 0;
        var allHealthyReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        const int messageCount = 200;

        healthySub.ApplicationMessageReceivedAsync += _ =>
        {
            if (Interlocked.Increment(ref healthyReceived) == messageCount)
            {
                allHealthyReceived.TrySetResult();
            }

            return Task.CompletedTask;
        };

        await healthySub.SubscribeAsync("bulk/stream", MqttQualityOfServiceLevel.AtMostOnce);

        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-bulk-pub");
        byte[] payload = new byte[32_768];

        for (int i = 0; i < messageCount; i++)
        {
            var msg = new MqttApplicationMessageBuilder()
                .WithTopic("bulk/stream")
                .WithPayload(payload)
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtMostOnce)
                .Build();
            await publisher.PublishAsync(msg).WaitAsync(TimeSpan.FromSeconds(5));

            if ((i + 1) % 10 == 0)
            {
                await Task.Delay(5);
            }
        }

        await allHealthyReceived.Task.WaitAsync(TimeSpan.FromSeconds(10));
        healthyReceived.Should().Be(messageCount);

        // Drain the slow socket after verification so broker teardown completes cleanly (blocked teardown is tested separately).
        using var drainCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(300));
        Task drainTask = Task.Run(async () =>
        {
            byte[] drainBuffer = new byte[65_536];
            try
            {
                while (await slowStream.ReadAsync(drainBuffer, drainCts.Token) > 0) { }
            }
            catch
            {
            }
        });

        await publisher.DisconnectAsync();
        await healthySub.DisconnectAsync();
        await drainTask;
    }

    [Fact]
    public async Task StopAsync_WithBlockedSlowSubscriber_CompletesWithoutThrowing()
    {
        var options = new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0
        };
        await using var broker = new NottMQBroker(options);
        await broker.StartAsync();

        // Non-reading subscriber whose outbound PipeWriter will still hold unflushed data on shutdown.
        using var slowTcp = new TcpClient { ReceiveBufferSize = 4096 };
        await slowTcp.ConnectAsync("127.0.0.1", broker.Port);
        await using NetworkStream slowStream = slowTcp.GetStream();

        await SendPacketAsync(slowStream, new ConnectPacket { ClientId = "it-blocked-stop-sub", KeepAliveSeconds = 0 });
        await SendPacketAsync(slowStream, new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("stop/blocked"), MqttQoS.AtMostOnce)]
        });

        DateTime subDeadline = DateTime.UtcNow.AddSeconds(5);
        while (broker.TopicTrie.SubscriptionCount < 1 && DateTime.UtcNow < subDeadline)
        {
            await Task.Delay(10);
        }

        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-blocked-stop-pub");
        byte[] payload = new byte[60_000];
        for (int i = 0; i < 60; i++)
        {
            var msg = new MqttApplicationMessageBuilder()
                .WithTopic("stop/blocked")
                .WithPayload(payload)
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtMostOnce)
                .Build();
            await publisher.PublishAsync(msg).WaitAsync(TimeSpan.FromSeconds(5));
        }

        Func<Task> stopAct = async () => await broker.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
        await stopAct.Should().NotThrowAsync();
    }

    [Fact]
    public async Task ManyConcurrentPublishersToSingleSubscriber_DeliverAllPacketsUncorrupted()
    {
        const int publisherCount = 8;
        const int messagesPerPublisher = 50;
        const int totalExpected = publisherCount * messagesPerPublisher;

        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient subscriber = await ConnectClientAsync(broker.Port, "it-fanin-sub");

        var received = new ConcurrentBag<string>();
        var allReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.ApplicationMessageReceivedAsync += args =>
        {
            received.Add(Encoding.UTF8.GetString(args.ApplicationMessage.Payload));
            if (received.Count == totalExpected)
            {
                allReceived.TrySetResult();
            }

            return Task.CompletedTask;
        };

        await subscriber.SubscribeAsync("fanin/stream", MqttQualityOfServiceLevel.AtLeastOnce);

        var publishers = new IMqttClient[publisherCount];
        for (int p = 0; p < publisherCount; p++)
        {
            publishers[p] = await ConnectClientAsync(broker.Port, $"it-fanin-pub-{p}");
        }

        try
        {
            var expected = new HashSet<string>(StringComparer.Ordinal);
            for (int p = 0; p < publisherCount; p++)
            {
                for (int m = 0; m < messagesPerPublisher; m++)
                {
                    expected.Add($"pub-{p}-msg-{m}");
                }
            }

            Task[] sendTasks = Enumerable.Range(0, publisherCount).Select(p => Task.Run(async () =>
            {
                for (int m = 0; m < messagesPerPublisher; m++)
                {
                    await publishers[p].PublishStringAsync(
                        "fanin/stream",
                        $"pub-{p}-msg-{m}",
                        MqttQualityOfServiceLevel.AtLeastOnce);
                }
            })).ToArray();

            await Task.WhenAll(sendTasks);
            await allReceived.Task.WaitAsync(TimeSpan.FromSeconds(10));

            received.Should().HaveCount(totalExpected);
            received.ToHashSet(StringComparer.Ordinal).Should().BeEquivalentTo(expected);
        }
        finally
        {
            foreach (IMqttClient pub in publishers)
            {
                await pub.DisconnectAsync();
                pub.Dispose();
            }
        }

        await subscriber.DisconnectAsync();
    }

    private static async Task SendPacketAsync(NetworkStream stream, MqttPacket packet)
    {
        var writer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(packet, writer);
        await stream.WriteAsync(writer.WrittenMemory);
        await stream.FlushAsync();
    }
}
