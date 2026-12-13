using System.Buffers;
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

public class QoS1DeliveryTests
{
    private static async Task<NottMQBroker> StartBrokerAsync(BrokerOptions? options = null)
    {
        var broker = new NottMQBroker(options ?? new BrokerOptions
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
    public async Task Subscribe_QoS2Request_GrantsQoS1InSubAck()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient client = await ConnectClientAsync(broker.Port, "it-qos1-sub-1");

        MqttClientSubscribeResult result = await client.SubscribeAsync(
            "sensors/pressure",
            MqttQualityOfServiceLevel.ExactlyOnce);

        result.Items.Should().ContainSingle();
        result.Items.First().ResultCode.Should().Be(MqttClientSubscribeResultCode.GrantedQoS1);

        await client.DisconnectAsync();
    }

    [Fact]
    public async Task PublishQoS1_PublisherReceivesPubAck_AndSubscriberReceivesQoS1()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient subscriber = await ConnectClientAsync(broker.Port, "it-qos1-sub-2");
        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-qos1-pub-2");

        var received = new TaskCompletionSource<(string Topic, string Payload, MqttQualityOfServiceLevel QoS)>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        subscriber.ApplicationMessageReceivedAsync += args =>
        {
            string payload = Encoding.UTF8.GetString(args.ApplicationMessage.Payload);
            received.TrySetResult((
                args.ApplicationMessage.Topic,
                payload,
                args.ApplicationMessage.QualityOfServiceLevel));
            return Task.CompletedTask;
        };

        await subscriber.SubscribeAsync("sensors/room1/temp", MqttQualityOfServiceLevel.AtLeastOnce);

        MqttClientPublishResult pubResult = await publisher.PublishStringAsync(
            "sensors/room1/temp",
            "23.8",
            MqttQualityOfServiceLevel.AtLeastOnce);

        pubResult.IsSuccess.Should().BeTrue();
        pubResult.ReasonCode.Should().Be(MqttClientPublishReasonCode.Success);

        (string topic, string payload, MqttQualityOfServiceLevel qos) =
            await received.Task.WaitAsync(TimeSpan.FromSeconds(5));

        topic.Should().Be("sensors/room1/temp");
        payload.Should().Be("23.8");
        qos.Should().Be(MqttQualityOfServiceLevel.AtLeastOnce);

        await subscriber.DisconnectAsync();
        await publisher.DisconnectAsync();
    }

    [Fact]
    public async Task PublishQoS1_SubscriberWithQoS0_DeliversAtQoS0()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient subscriber = await ConnectClientAsync(broker.Port, "it-qos1-sub-3");
        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-qos1-pub-3");

        var receivedQoS = new TaskCompletionSource<MqttQualityOfServiceLevel>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        subscriber.ApplicationMessageReceivedAsync += args =>
        {
            receivedQoS.TrySetResult(args.ApplicationMessage.QualityOfServiceLevel);
            return Task.CompletedTask;
        };

        await subscriber.SubscribeAsync("sensors/temp", MqttQualityOfServiceLevel.AtMostOnce);
        await publisher.PublishStringAsync("sensors/temp", "20", MqttQualityOfServiceLevel.AtLeastOnce);

        MqttQualityOfServiceLevel qos = await receivedQoS.Task.WaitAsync(TimeSpan.FromSeconds(5));
        qos.Should().Be(MqttQualityOfServiceLevel.AtMostOnce);

        await subscriber.DisconnectAsync();
        await publisher.DisconnectAsync();
    }

    [Fact]
    public async Task PublishQoS0_SubscriberWithQoS1_DeliversAtQoS0()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient subscriber = await ConnectClientAsync(broker.Port, "it-qos1-sub-4");
        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-qos1-pub-4");

        var receivedQoS = new TaskCompletionSource<MqttQualityOfServiceLevel>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        subscriber.ApplicationMessageReceivedAsync += args =>
        {
            receivedQoS.TrySetResult(args.ApplicationMessage.QualityOfServiceLevel);
            return Task.CompletedTask;
        };

        await subscriber.SubscribeAsync("sensors/temp", MqttQualityOfServiceLevel.AtLeastOnce);
        await publisher.PublishStringAsync("sensors/temp", "20", MqttQualityOfServiceLevel.AtMostOnce);

        MqttQualityOfServiceLevel qos = await receivedQoS.Task.WaitAsync(TimeSpan.FromSeconds(5));
        qos.Should().Be(MqttQualityOfServiceLevel.AtMostOnce);

        await subscriber.DisconnectAsync();
        await publisher.DisconnectAsync();
    }

    [Fact]
    public async Task PublishQoS2_ClosesClientConnection()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient client = await ConnectClientAsync(broker.Port, "it-qos2-reject");

        var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        client.DisconnectedAsync += _ =>
        {
            disconnected.TrySetResult();
            return Task.CompletedTask;
        };

        // Send QoS 2 PUBLISH; broker must close the connection per documented scope.
        try
        {
            await client.PublishStringAsync("sensors/temp", "99", MqttQualityOfServiceLevel.ExactlyOnce);
        }
        catch
        {
            // Connection may close before PUBREC arrives.
        }

        await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        client.IsConnected.Should().BeFalse();
    }

    [Fact]
    public async Task PublishQoS1_UnackedBySubscriber_BrokerResendsWithDupFlag()
    {
        await using NottMQBroker broker = await StartBrokerAsync(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            QoS1RetryInterval = TimeSpan.FromMilliseconds(150),
            QoS1RetryCheckInterval = TimeSpan.FromMilliseconds(50),
            QoS1MaxRetries = 3
        });

        using var rawSubscriber = new TcpClient();
        await rawSubscriber.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = rawSubscriber.GetStream();

        await SendPacketAsync(stream, new ConnectPacket { ClientId = "raw-qos1-sub" });
        (await ReadPacketAsync(stream)).Should().BeOfType<ConnAckPacket>();

        await SendPacketAsync(stream, new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("alerts/#"), MqttQoS.AtLeastOnce)]
        });
        (await ReadPacketAsync(stream)).Should().BeOfType<SubAckPacket>();

        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-qos1-pub-retry");
        await publisher.PublishStringAsync("alerts/fire", "1", MqttQualityOfServiceLevel.AtLeastOnce);

        // First delivery: DUP = false. Intentionally withhold PUBACK.
        var first = (await ReadPacketAsync(stream)).Should().BeOfType<PublishPacket>().Subject;
        first.Duplicate.Should().BeFalse();
        first.QualityOfService.Should().Be(MqttQoS.AtLeastOnce);

        // Retransmission: DUP = true with the same PacketId.
        var resent = (await ReadPacketAsync(stream)).Should().BeOfType<PublishPacket>().Subject;
        resent.Duplicate.Should().BeTrue();
        resent.PacketId.Should().Be(first.PacketId);

        // Acknowledge so retry stops cleanly.
        await SendPacketAsync(stream, new PubAckPacket { PacketId = first.PacketId!.Value });
        await publisher.DisconnectAsync();
    }

    [Fact]
    public async Task PublishQoS1_SlowSubscriberExceedsOutboundQueueLimit_IsDisconnectedWhileFastSubscriberReceivesAll()
    {
        await using NottMQBroker broker = await StartBrokerAsync(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            MaxOutboundQueueBytes = 2 * 1024 * 1024,
            QoS1RetryInterval = TimeSpan.FromMilliseconds(100),
            QoS1RetryCheckInterval = TimeSpan.FromMilliseconds(50)
        });

        // Raw TCP subscriber subscribes at QoS 1, then stops reading from its socket.
        using var slowClient = new TcpClient { ReceiveBufferSize = 4096 };
        await slowClient.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream slowStream = slowClient.GetStream();

        await SendPacketAsync(slowStream, new ConnectPacket { ClientId = "it-qos1-slow" });
        (await ReadPacketAsync(slowStream)).Should().BeOfType<ConnAckPacket>();
        await SendPacketAsync(slowStream, new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("backpressure/q1"), MqttQoS.AtLeastOnce)]
        });
        (await ReadPacketAsync(slowStream)).Should().BeOfType<SubAckPacket>();

        // Fast subscriber on the same topic must receive all messages unaffected.
        using IMqttClient fastSub = new MqttClientFactory().CreateMqttClient();
        int fastReceived = 0;
        var allFastReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        const int messageCount = 200;
        fastSub.ApplicationMessageReceivedAsync += _ =>
        {
            if (Interlocked.Increment(ref fastReceived) == messageCount)
            {
                allFastReceived.TrySetResult();
            }

            return Task.CompletedTask;
        };

        await fastSub.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("it-qos1-fast")
            .Build());
        await fastSub.SubscribeAsync("backpressure/q1", MqttQualityOfServiceLevel.AtLeastOnce);

        using IMqttClient publisher = await ConnectClientAsync(broker.Port, "it-qos1-pub-bp");
        byte[] payload = new byte[32_768];
        Array.Fill(payload, (byte)'x');

        for (int i = 0; i < messageCount; i++)
        {
            await publisher.PublishBinaryAsync("backpressure/q1", payload, MqttQualityOfServiceLevel.AtLeastOnce)
                .WaitAsync(TimeSpan.FromSeconds(5));

            if ((i + 1) % 10 == 0)
            {
                await Task.Delay(5);
            }
        }

        await allFastReceived.Task.WaitAsync(TimeSpan.FromSeconds(10));
        fastReceived.Should().Be(messageCount);

        // The slow QoS 1 subscriber must be disconnected by the broker to bound outbound memory.
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (broker.SessionManager.TryGetSession("it-qos1-slow", out _) && DateTime.UtcNow < deadline)
        {
            await Task.Delay(25);
        }

        broker.SessionManager.TryGetSession("it-qos1-slow", out _).Should().BeFalse();

        await publisher.DisconnectAsync();
        await fastSub.DisconnectAsync();
    }

    private static async Task SendPacketAsync(NetworkStream stream, MqttPacket packet)
    {
        var writer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(packet, writer);
        await stream.WriteAsync(writer.WrittenMemory);
        await stream.FlushAsync();
    }

    private static async Task<MqttPacket> ReadPacketAsync(NetworkStream stream)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        byte[] buffer = new byte[4096];
        int totalRead = 0;

        while (true)
        {
            int read = await stream.ReadAsync(buffer.AsMemory(totalRead), cts.Token);
            if (read == 0)
            {
                throw new EndOfStreamException("Connection closed before full MQTT packet was received.");
            }

            totalRead += read;
            var seq = new ReadOnlySequence<byte>(buffer, 0, totalRead);
            if (MqttDecoder.TryDecode(seq, out MqttPacket? packet, out _, out _) && packet is not null)
            {
                return packet;
            }
        }
    }
}
