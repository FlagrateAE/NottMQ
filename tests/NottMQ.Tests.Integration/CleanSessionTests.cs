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

public class CleanSessionTests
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

    private static async Task<IMqttClient> ConnectClientAsync(int port, string clientId, bool cleanSession)
    {
        IMqttClient client = new MqttClientFactory().CreateMqttClient();
        await client.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId(clientId)
            .WithCleanSession(cleanSession)
            .Build());
        return client;
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        DateTime deadline = DateTime.UtcNow + timeout;
        while (!condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20);
        }
    }

    [Fact]
    public async Task CleanSessionFalse_ReconnectResumesSubscriptionsAndSetsSessionPresent()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using (IMqttClient sub1 = await ConnectClientAsync(broker.Port, "it-cs-resume", cleanSession: false))
        {
            await sub1.SubscribeAsync("persist/topic", MqttQualityOfServiceLevel.AtLeastOnce);
            await sub1.DisconnectAsync();
        }

        await WaitUntilAsync(() => broker.SessionManager.StoredSessionCount == 1, TimeSpan.FromSeconds(2));

        using IMqttClient sub2 = new MqttClientFactory().CreateMqttClient();
        var received = new ConcurrentQueue<string>();
        var gotMessage = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        sub2.ApplicationMessageReceivedAsync += args =>
        {
            received.Enqueue(Encoding.UTF8.GetString(args.ApplicationMessage.Payload));
            gotMessage.TrySetResult();
            return Task.CompletedTask;
        };

        MqttClientConnectResult connectResult = await sub2.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("it-cs-resume")
            .WithCleanSession(false)
            .Build());

        connectResult.IsSessionPresent.Should().BeTrue();

        using IMqttClient pub = await ConnectClientAsync(broker.Port, "it-cs-pub-1", cleanSession: true);
        await pub.PublishStringAsync("persist/topic", "after-resume", MqttQualityOfServiceLevel.AtLeastOnce);

        await gotMessage.Task.WaitAsync(TimeSpan.FromSeconds(5));
        received.Should().Equal("after-resume");
    }

    [Fact]
    public async Task CleanSessionFalse_DeliversOfflineQoS1MessagesInOrderAndDropsQoS0()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using (IMqttClient sub1 = await ConnectClientAsync(broker.Port, "it-cs-offline", cleanSession: false))
        {
            await sub1.SubscribeAsync("offline/#", MqttQualityOfServiceLevel.AtLeastOnce);
            await sub1.DisconnectAsync();
        }

        await WaitUntilAsync(() => broker.SessionManager.StoredSessionCount == 1, TimeSpan.FromSeconds(2));

        using IMqttClient pub = await ConnectClientAsync(broker.Port, "it-cs-pub-2", cleanSession: true);
        await pub.PublishStringAsync("offline/q0", "drop-me", MqttQualityOfServiceLevel.AtMostOnce);
        await pub.PublishStringAsync("offline/q1", "first", MqttQualityOfServiceLevel.AtLeastOnce);
        await pub.PublishStringAsync("offline/q1", "second", MqttQualityOfServiceLevel.AtLeastOnce);
        await pub.PublishStringAsync("offline/q1", "third", MqttQualityOfServiceLevel.AtLeastOnce);

        using IMqttClient sub2 = new MqttClientFactory().CreateMqttClient();
        var received = new ConcurrentQueue<string>();
        var allDelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        sub2.ApplicationMessageReceivedAsync += args =>
        {
            received.Enqueue(Encoding.UTF8.GetString(args.ApplicationMessage.Payload));
            if (received.Count == 3)
            {
                allDelivered.TrySetResult();
            }
            return Task.CompletedTask;
        };

        MqttClientConnectResult connectResult = await sub2.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("it-cs-offline")
            .WithCleanSession(false)
            .Build());

        connectResult.IsSessionPresent.Should().BeTrue();
        await allDelivered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        received.Should().Equal("first", "second", "third");
    }

    [Fact]
    public async Task CleanSessionFalse_UnackedQoS1_IsRedeliveredWithDupFlagOnReconnect()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        ushort initialPacketId;
        using (var rawSub1 = new TcpClient())
        {
            await rawSub1.ConnectAsync(IPAddress.Loopback, broker.Port);
            await using NetworkStream stream1 = rawSub1.GetStream();
            var reader1 = new PacketReader(stream1);

            await SendPacketAsync(stream1, new ConnectPacket { ClientId = "it-cs-dup", CleanSession = false });
            ConnAckPacket connAck1 = (await reader1.ReadPacketAsync()).Should().BeOfType<ConnAckPacket>().Which;
            connAck1.SessionPresent.Should().BeFalse();

            await SendPacketAsync(stream1, new SubscribePacket
            {
                PacketId = PacketId.Parse(1),
                Subscriptions = [new TopicSubscription(TopicFilter.Parse("dup/t"), MqttQoS.AtLeastOnce)]
            });
            (await reader1.ReadPacketAsync()).Should().BeOfType<SubAckPacket>();

            using IMqttClient pub = await ConnectClientAsync(broker.Port, "it-cs-pub-3", cleanSession: true);
            await pub.PublishStringAsync("dup/t", "unacked", MqttQualityOfServiceLevel.AtLeastOnce);

            PublishPacket delivered = (await reader1.ReadPacketAsync()).Should().BeOfType<PublishPacket>().Which;
            delivered.Duplicate.Should().BeFalse();
            initialPacketId = delivered.PacketId!.Value.Value;
            // Drop TCP connection without sending PUBACK.
        }

        await WaitUntilAsync(() => broker.SessionManager.StoredSessionCount == 1, TimeSpan.FromSeconds(2));

        using var rawSub2 = new TcpClient();
        await rawSub2.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream2 = rawSub2.GetStream();
        var reader2 = new PacketReader(stream2);

        await SendPacketAsync(stream2, new ConnectPacket { ClientId = "it-cs-dup", CleanSession = false });
        ConnAckPacket connAck2 = (await reader2.ReadPacketAsync()).Should().BeOfType<ConnAckPacket>().Which;
        connAck2.SessionPresent.Should().BeTrue();

        PublishPacket redelivered = (await reader2.ReadPacketAsync()).Should().BeOfType<PublishPacket>().Which;
        redelivered.Duplicate.Should().BeTrue();
        redelivered.PacketId!.Value.Value.Should().Be(initialPacketId);
        Encoding.UTF8.GetString(redelivered.Payload.Span).Should().Be("unacked");
    }

    [Fact]
    public async Task CleanSessionTrue_AfterOfflineCleanSessionFalse_DiscardsSubscriptionsAndQueue()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using (IMqttClient sub1 = await ConnectClientAsync(broker.Port, "it-cs-discard", cleanSession: false))
        {
            await sub1.SubscribeAsync("discard/t", MqttQualityOfServiceLevel.AtLeastOnce);
            await sub1.DisconnectAsync();
        }

        await WaitUntilAsync(() => broker.SessionManager.StoredSessionCount == 1, TimeSpan.FromSeconds(2));

        using IMqttClient pub = await ConnectClientAsync(broker.Port, "it-cs-pub-4", cleanSession: true);
        await pub.PublishStringAsync("discard/t", "queued-before-clean", MqttQualityOfServiceLevel.AtLeastOnce);

        using IMqttClient sub2 = new MqttClientFactory().CreateMqttClient();
        var received = new ConcurrentQueue<string>();
        sub2.ApplicationMessageReceivedAsync += args =>
        {
            received.Enqueue(Encoding.UTF8.GetString(args.ApplicationMessage.Payload));
            return Task.CompletedTask;
        };

        MqttClientConnectResult connectResult = await sub2.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("it-cs-discard")
            .WithCleanSession(true)
            .Build());

        connectResult.IsSessionPresent.Should().BeFalse();
        await pub.PublishStringAsync("discard/t", "after-clean", MqttQualityOfServiceLevel.AtLeastOnce);
        await sub2.PingAsync();

        received.Should().BeEmpty();
        broker.SessionManager.StoredSessionCount.Should().Be(0);
    }

    [Fact]
    public async Task CleanSessionFalse_OnlineTakeover_PreservesSubscriptionsAndSetsSessionPresent()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using IMqttClient oldConn = await ConnectClientAsync(broker.Port, "it-cs-takeover", cleanSession: false);
        await oldConn.SubscribeAsync("takeover/t", MqttQualityOfServiceLevel.AtLeastOnce);

        using IMqttClient newConn = new MqttClientFactory().CreateMqttClient();
        var received = new ConcurrentQueue<string>();
        var gotMessage = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        newConn.ApplicationMessageReceivedAsync += args =>
        {
            received.Enqueue(Encoding.UTF8.GetString(args.ApplicationMessage.Payload));
            gotMessage.TrySetResult();
            return Task.CompletedTask;
        };

        MqttClientConnectResult connectResult = await newConn.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("it-cs-takeover")
            .WithCleanSession(false)
            .Build());

        connectResult.IsSessionPresent.Should().BeTrue();

        using IMqttClient pub = await ConnectClientAsync(broker.Port, "it-cs-pub-5", cleanSession: true);
        await pub.PublishStringAsync("takeover/t", "routed-to-new", MqttQualityOfServiceLevel.AtLeastOnce);

        await gotMessage.Task.WaitAsync(TimeSpan.FromSeconds(5));
        received.Should().Equal("routed-to-new");
    }

    [Fact]
    public async Task ExpiredOfflineSession_PurgedByBrokerSweep_RemovesStoredStateAndSubscriptions()
    {
        await using NottMQBroker broker = await StartBrokerAsync(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            OfflineSessionExpiry = TimeSpan.FromMilliseconds(150)
        });

        using (IMqttClient sub = await ConnectClientAsync(broker.Port, "it-cs-expiry", cleanSession: false))
        {
            await sub.SubscribeAsync("expiry/t", MqttQualityOfServiceLevel.AtLeastOnce);
            await sub.DisconnectAsync();
        }

        await WaitUntilAsync(
            () => broker.SessionManager.StoredSessionCount == 0 && broker.TopicTrie.SubscriptionCount == 0,
            TimeSpan.FromSeconds(3));

        broker.SessionManager.StoredSessionCount.Should().Be(0);
        broker.TopicTrie.SubscriptionCount.Should().Be(0);
    }

    private static async Task SendPacketAsync(NetworkStream stream, MqttPacket packet)
    {
        var writer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(packet, writer);
        await stream.WriteAsync(writer.WrittenMemory);
        await stream.FlushAsync();
    }

    private sealed class PacketReader(NetworkStream stream)
    {
        private readonly List<byte> _buffer = [];
        private readonly byte[] _temp = new byte[1024];

        public async Task<MqttPacket> ReadPacketAsync()
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

            while (true)
            {
                var seq = new ReadOnlySequence<byte>(_buffer.ToArray());
                if (MqttDecoder.TryDecode(ref seq, out MqttPacket? packet) && packet is not null)
                {
                    int consumed = _buffer.Count - (int)seq.Length;
                    _buffer.RemoveRange(0, consumed);
                    return packet;
                }

                int read = await stream.ReadAsync(_temp, cts.Token);
                if (read == 0)
                {
                    throw new EndOfStreamException("Connection closed before a complete MQTT packet arrived.");
                }

                for (int i = 0; i < read; i++)
                {
                    _buffer.Add(_temp[i]);
                }
            }
        }
    }
}
