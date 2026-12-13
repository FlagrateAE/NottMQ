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

public class LwtTests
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

    private static async Task<IMqttClient> ConnectClientAsync(
        int port,
        string clientId,
        Action<MqttClientOptionsBuilder>? configure = null)
    {
        IMqttClient client = new MqttClientFactory().CreateMqttClient();
        var builder = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId(clientId)
            .WithCleanSession(true);
        configure?.Invoke(builder);
        await client.ConnectAsync(builder.Build());
        return client;
    }

    private static ReadOnlyMemory<byte> EncodePacket(MqttPacket packet)
    {
        var writer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(packet, writer);
        return writer.WrittenMemory;
    }

    private static async Task<TcpClient> ConnectRawWithConnectPacketAsync(int port, ConnectPacket connect)
    {
        var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, port);
        NetworkStream stream = tcp.GetStream();

        await stream.WriteAsync(EncodePacket(connect));
        await stream.FlushAsync();

        byte[] ack = new byte[4];
        int read = await stream.ReadAsync(ack);
        read.Should().Be(4);
        ack[0].Should().Be(0x20);
        ack[3].Should().Be((byte)ConnectReturnCode.Accepted);
        return tcp;
    }

    [Fact]
    public async Task AbruptTcpDisconnect_PublishesWillToSubscriber()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient sub = await ConnectClientAsync(broker.Port, "it-lwt-sub-1");

        MqttApplicationMessage? received = null;
        var gotWill = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        sub.ApplicationMessageReceivedAsync += args =>
        {
            received = args.ApplicationMessage;
            gotWill.TrySetResult();
            return Task.CompletedTask;
        };
        await sub.SubscribeAsync("devices/dev-1/status", MqttQualityOfServiceLevel.AtLeastOnce);

        using (TcpClient raw = await ConnectRawWithConnectPacketAsync(
                   broker.Port,
                   new ConnectPacket
                   {
                       ClientId = "dev-1",
                       CleanSession = true,
                       KeepAliveSeconds = 60,
                       Will = new MqttWill(
                           TopicName.Parse("devices/dev-1/status"),
                           "offline"u8.ToArray(),
                           MqttQoS.AtLeastOnce,
                           Retain: true)
                   }))
        {
            raw.Client.LingerState = new LingerOption(true, 0);
        }

        await gotWill.Task.WaitAsync(TimeSpan.FromSeconds(5));
        received.Should().NotBeNull();
        received!.Topic.Should().Be("devices/dev-1/status");
        Encoding.UTF8.GetString(received.Payload).Should().Be("offline");
        received.QualityOfServiceLevel.Should().Be(MqttQualityOfServiceLevel.AtLeastOnce);
        received.Retain.Should().BeFalse();
    }

    [Fact]
    public async Task CleanDisconnect_DoesNotPublishWill()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient sub = await ConnectClientAsync(broker.Port, "it-lwt-sub-2");

        var gotMessage = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        sub.ApplicationMessageReceivedAsync += _ =>
        {
            gotMessage.TrySetResult();
            return Task.CompletedTask;
        };
        await sub.SubscribeAsync("devices/dev-clean/status", MqttQualityOfServiceLevel.AtMostOnce);

        using IMqttClient pub = await ConnectClientAsync(broker.Port, "dev-clean", b => b
            .WithWillTopic("devices/dev-clean/status")
            .WithWillPayload("offline"u8.ToArray())
            .WithWillQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .WithWillRetain(true));

        await pub.DisconnectAsync();

        Task completed = await Task.WhenAny(gotMessage.Task, Task.Delay(250));
        completed.Should().NotBe(gotMessage.Task);
        broker.RetainedMessageStore.Count.Should().Be(0);
    }

    [Fact]
    public async Task WillWithRetain_DeliversToSubsequentSubscriberWithRetainTrue()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using (TcpClient raw = await ConnectRawWithConnectPacketAsync(
                   broker.Port,
                   new ConnectPacket
                   {
                       ClientId = "dev-retain-lwt",
                       CleanSession = true,
                       KeepAliveSeconds = 60,
                       Will = new MqttWill(
                           TopicName.Parse("devices/dev-retain/status"),
                           "dead"u8.ToArray(),
                           MqttQoS.AtLeastOnce,
                           Retain: true)
                   }))
        {
            raw.Client.LingerState = new LingerOption(true, 0);
        }

        DateTime deadline = DateTime.UtcNow.AddSeconds(3);
        while (broker.RetainedMessageStore.Count == 0 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20);
        }
        broker.RetainedMessageStore.Count.Should().Be(1);

        using IMqttClient lateSub = await ConnectClientAsync(broker.Port, "it-lwt-late-sub");
        MqttApplicationMessage? received = null;
        var gotWill = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lateSub.ApplicationMessageReceivedAsync += args =>
        {
            received = args.ApplicationMessage;
            gotWill.TrySetResult();
            return Task.CompletedTask;
        };
        await lateSub.SubscribeAsync("devices/dev-retain/status", MqttQualityOfServiceLevel.AtMostOnce);

        await gotWill.Task.WaitAsync(TimeSpan.FromSeconds(5));
        received.Should().NotBeNull();
        Encoding.UTF8.GetString(received!.Payload).Should().Be("dead");
        received.Retain.Should().BeTrue();
    }

    [Fact]
    public async Task KeepAliveTimeout_PublishesWillAutomatically()
    {
        await using NottMQBroker broker = await StartBrokerAsync(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            KeepAliveCheckInterval = TimeSpan.FromMilliseconds(50)
        });

        using IMqttClient sub = await ConnectClientAsync(broker.Port, "it-lwt-sub-ka");
        MqttApplicationMessage? received = null;
        var gotWill = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        sub.ApplicationMessageReceivedAsync += args =>
        {
            received = args.ApplicationMessage;
            gotWill.TrySetResult();
            return Task.CompletedTask;
        };
        await sub.SubscribeAsync("devices/ka-1/status", MqttQualityOfServiceLevel.AtMostOnce);

        using TcpClient silentClient = await ConnectRawWithConnectPacketAsync(
            broker.Port,
            new ConnectPacket
            {
                ClientId = "ka-1",
                CleanSession = true,
                KeepAliveSeconds = 1,
                Will = new MqttWill(
                    TopicName.Parse("devices/ka-1/status"),
                    "timeout"u8.ToArray(),
                    MqttQoS.AtMostOnce)
            });

        await gotWill.Task.WaitAsync(TimeSpan.FromSeconds(5));
        received.Should().NotBeNull();
        Encoding.UTF8.GetString(received!.Payload).Should().Be("timeout");
    }

    [Fact]
    public async Task SessionTakeover_PublishesEvictedClientWill()
    {
        await using NottMQBroker broker = await StartBrokerAsync();
        using IMqttClient sub = await ConnectClientAsync(broker.Port, "it-lwt-sub-takeover");

        MqttApplicationMessage? received = null;
        var gotWill = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        sub.ApplicationMessageReceivedAsync += args =>
        {
            received = args.ApplicationMessage;
            gotWill.TrySetResult();
            return Task.CompletedTask;
        };
        await sub.SubscribeAsync("devices/takeover/status", MqttQualityOfServiceLevel.AtMostOnce);

        using TcpClient original = await ConnectRawWithConnectPacketAsync(
            broker.Port,
            new ConnectPacket
            {
                ClientId = "dev-takeover",
                CleanSession = true,
                KeepAliveSeconds = 60,
                Will = new MqttWill(
                    TopicName.Parse("devices/takeover/status"),
                    "evicted"u8.ToArray(),
                    MqttQoS.AtMostOnce)
            });

        using IMqttClient replacement = await ConnectClientAsync(broker.Port, "dev-takeover");

        await gotWill.Task.WaitAsync(TimeSpan.FromSeconds(5));
        received.Should().NotBeNull();
        Encoding.UTF8.GetString(received!.Payload).Should().Be("evicted");
    }

    [Fact]
    public async Task ConnectWithWillQoS2_ReturnsConnAckNotAuthorized()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, broker.Port);
        NetworkStream stream = tcp.GetStream();

        await stream.WriteAsync(EncodePacket(new ConnectPacket
        {
            ClientId = "dev-qos2-will",
            CleanSession = true,
            KeepAliveSeconds = 60,
            Will = new MqttWill(
                TopicName.Parse("devices/qos2/status"),
                "offline"u8.ToArray(),
                MqttQoS.ExactlyOnce)
        }));
        await stream.FlushAsync();

        byte[] ack = new byte[4];
        int read = await stream.ReadAsync(ack);
        read.Should().Be(4);
        ack[0].Should().Be(0x20);
        ack[2].Should().Be(0x00);
        ack[3].Should().Be((byte)ConnectReturnCode.NotAuthorized);
    }
}
