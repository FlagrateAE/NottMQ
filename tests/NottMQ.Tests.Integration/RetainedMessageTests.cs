using System.Collections.Concurrent;
using System.Net;
using System.Text;
using FluentAssertions;
using MQTTnet;
using MQTTnet.Formatter;
using MQTTnet.Protocol;
using NottMQ.Core.Configuration;
using NottMQ.Server;

namespace NottMQ.Tests.Integration;

public class RetainedMessageTests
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

    private static async Task<IMqttClient> ConnectClientAsync(int port, string clientId, bool cleanSession = true)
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
    public async Task PublishRetainedBeforeSubscribe_DeliversToLateSubscriberWithRetainTrue()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using (IMqttClient pub = await ConnectClientAsync(broker.Port, "it-ret-pub-1"))
        {
            await pub.PublishAsync(new MqttApplicationMessageBuilder()
                .WithTopic("sensors/room1/temp")
                .WithPayload("21.5")
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtMostOnce)
                .WithRetainFlag(true)
                .Build());
            await pub.DisconnectAsync();
        }

        await WaitUntilAsync(() => broker.RetainedMessageStore.Count == 1, TimeSpan.FromSeconds(2));

        using IMqttClient sub = await ConnectClientAsync(broker.Port, "it-ret-sub-1");
        MqttApplicationMessage? received = null;
        var gotMessage = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        sub.ApplicationMessageReceivedAsync += args =>
        {
            received = args.ApplicationMessage;
            gotMessage.TrySetResult();
            return Task.CompletedTask;
        };

        await sub.SubscribeAsync("sensors/room1/temp", MqttQualityOfServiceLevel.AtMostOnce);
        await gotMessage.Task.WaitAsync(TimeSpan.FromSeconds(2));

        received.Should().NotBeNull();
        received!.Retain.Should().BeTrue();
        Encoding.UTF8.GetString(received.Payload).Should().Be("21.5");
    }

    [Fact]
    public async Task PublishRetained_LiveSubscriberReceivesRetainFalse_LateSubscriberReceivesRetainTrue()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using IMqttClient liveSub = await ConnectClientAsync(broker.Port, "it-ret-live");
        MqttApplicationMessage? liveMsg = null;
        var gotLive = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        liveSub.ApplicationMessageReceivedAsync += args =>
        {
            liveMsg = args.ApplicationMessage;
            gotLive.TrySetResult();
            return Task.CompletedTask;
        };
        await liveSub.SubscribeAsync("status/node1", MqttQualityOfServiceLevel.AtMostOnce);

        using IMqttClient pub = await ConnectClientAsync(broker.Port, "it-ret-pub-2");
        await pub.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("status/node1")
            .WithPayload("online")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtMostOnce)
            .WithRetainFlag(true)
            .Build());

        await gotLive.Task.WaitAsync(TimeSpan.FromSeconds(2));
        liveMsg!.Retain.Should().BeFalse();
        Encoding.UTF8.GetString(liveMsg.Payload).Should().Be("online");

        using IMqttClient lateSub = await ConnectClientAsync(broker.Port, "it-ret-late");
        MqttApplicationMessage? lateMsg = null;
        var gotLate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lateSub.ApplicationMessageReceivedAsync += args =>
        {
            lateMsg = args.ApplicationMessage;
            gotLate.TrySetResult();
            return Task.CompletedTask;
        };
        await lateSub.SubscribeAsync("status/node1", MqttQualityOfServiceLevel.AtMostOnce);

        await gotLate.Task.WaitAsync(TimeSpan.FromSeconds(2));
        lateMsg!.Retain.Should().BeTrue();
        Encoding.UTF8.GetString(lateMsg.Payload).Should().Be("online");
    }

    [Fact]
    public async Task PublishRetainedOverwriteAndEmptyPayloadClear_WorksEndToEnd()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using IMqttClient pub = await ConnectClientAsync(broker.Port, "it-ret-pub-3");
        await pub.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("config/mode")
            .WithPayload("v1")
            .WithRetainFlag(true)
            .Build());
        await pub.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("config/mode")
            .WithPayload("v2")
            .WithRetainFlag(true)
            .Build());

        using (IMqttClient sub1 = await ConnectClientAsync(broker.Port, "it-ret-sub-over"))
        {
            MqttApplicationMessage? msg = null;
            var gotMsg = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            sub1.ApplicationMessageReceivedAsync += args =>
            {
                msg = args.ApplicationMessage;
                gotMsg.TrySetResult();
                return Task.CompletedTask;
            };
            await sub1.SubscribeAsync("config/mode", MqttQualityOfServiceLevel.AtMostOnce);
            await gotMsg.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Encoding.UTF8.GetString(msg!.Payload).Should().Be("v2");
        }

        // Zero-byte retained payload clears the retained message.
        await pub.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("config/mode")
            .WithPayload(Array.Empty<byte>())
            .WithRetainFlag(true)
            .Build());
        await WaitUntilAsync(() => broker.RetainedMessageStore.Count == 0, TimeSpan.FromSeconds(2));
        broker.RetainedMessageStore.Count.Should().Be(0);

        using IMqttClient sub2 = await ConnectClientAsync(broker.Port, "it-ret-sub-cleared");
        int receivedCount = 0;
        sub2.ApplicationMessageReceivedAsync += _ =>
        {
            Interlocked.Increment(ref receivedCount);
            return Task.CompletedTask;
        };
        await sub2.SubscribeAsync("config/mode", MqttQualityOfServiceLevel.AtMostOnce);
        await Task.Delay(200);
        Volatile.Read(ref receivedCount).Should().Be(0);
    }

    [Fact]
    public async Task WildcardRetainedSubscribe_SupportsPlusMultiLevelAndIsolatesSystemTopics()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using (IMqttClient pub = await ConnectClientAsync(broker.Port, "it-ret-pub-wild"))
        {
            foreach ((string topic, string payload) in new[]
                     {
                         ("$SYS/uptime", "100"),
                         ("app/a/1", "1"),
                         ("app/b/1", "2"),
                         ("app/a/1/extra", "3")
                     })
            {
                await pub.PublishAsync(new MqttApplicationMessageBuilder()
                    .WithTopic(topic)
                    .WithPayload(payload)
                    .WithRetainFlag(true)
                    .Build());
            }
        }

        await WaitUntilAsync(() => broker.RetainedMessageStore.Count == 4, TimeSpan.FromSeconds(2));

        using IMqttClient subAll = await ConnectClientAsync(broker.Port, "it-ret-sub-all");
        var allTopics = new ConcurrentBag<string>();
        subAll.ApplicationMessageReceivedAsync += args =>
        {
            allTopics.Add(args.ApplicationMessage.Topic);
            return Task.CompletedTask;
        };
        await subAll.SubscribeAsync("#", MqttQualityOfServiceLevel.AtMostOnce);
        await WaitUntilAsync(() => allTopics.Count == 3, TimeSpan.FromSeconds(2));
        await Task.Delay(100);
        allTopics.Should().BeEquivalentTo(["app/a/1", "app/a/1/extra", "app/b/1"]);

        using IMqttClient subPlus = await ConnectClientAsync(broker.Port, "it-ret-sub-plus");
        var plusTopics = new ConcurrentBag<string>();
        subPlus.ApplicationMessageReceivedAsync += args =>
        {
            plusTopics.Add(args.ApplicationMessage.Topic);
            return Task.CompletedTask;
        };
        await subPlus.SubscribeAsync("app/+/1", MqttQualityOfServiceLevel.AtMostOnce);
        await WaitUntilAsync(() => plusTopics.Count == 2, TimeSpan.FromSeconds(2));
        plusTopics.Should().BeEquivalentTo(["app/a/1", "app/b/1"]);

        using IMqttClient subSys = await ConnectClientAsync(broker.Port, "it-ret-sub-sys");
        var sysTopics = new ConcurrentBag<string>();
        subSys.ApplicationMessageReceivedAsync += args =>
        {
            sysTopics.Add(args.ApplicationMessage.Topic);
            return Task.CompletedTask;
        };
        await subSys.SubscribeAsync("$SYS/#", MqttQualityOfServiceLevel.AtMostOnce);
        await WaitUntilAsync(() => sysTopics.Count == 1, TimeSpan.FromSeconds(2));
        sysTopics.Should().BeEquivalentTo(["$SYS/uptime"]);
    }

    [Fact]
    public async Task QoS1RetainedMessage_DeliveredAndAcknowledgedOverTcp()
    {
        await using NottMQBroker broker = await StartBrokerAsync();

        using (IMqttClient pub = await ConnectClientAsync(broker.Port, "it-ret-pub-qos1"))
        {
            await pub.PublishAsync(new MqttApplicationMessageBuilder()
                .WithTopic("alerts/critical")
                .WithPayload("disk-full")
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .WithRetainFlag(true)
                .Build());
        }

        await WaitUntilAsync(() => broker.RetainedMessageStore.Count == 1, TimeSpan.FromSeconds(2));

        using IMqttClient sub = await ConnectClientAsync(broker.Port, "it-ret-sub-qos1");
        MqttApplicationMessage? msg = null;
        var gotMsg = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        sub.ApplicationMessageReceivedAsync += args =>
        {
            msg = args.ApplicationMessage;
            gotMsg.TrySetResult();
            return Task.CompletedTask;
        };

        await sub.SubscribeAsync("alerts/#", MqttQualityOfServiceLevel.AtLeastOnce);
        await gotMsg.Task.WaitAsync(TimeSpan.FromSeconds(2));

        msg.Should().NotBeNull();
        msg!.Retain.Should().BeTrue();
        msg.QualityOfServiceLevel.Should().Be(MqttQualityOfServiceLevel.AtLeastOnce);
        Encoding.UTF8.GetString(msg.Payload).Should().Be("disk-full");

        // Wait for MQTTnet to send PUBACK and broker to clear inflight tracking.
        await WaitUntilAsync(
            () => broker.SessionManager.TryGetSession("it-ret-sub-qos1", out var s)
                  && s.InflightQoS1Count == 0,
            TimeSpan.FromSeconds(2));
        broker.SessionManager.TryGetSession("it-ret-sub-qos1", out var session).Should().BeTrue();
        session!.InflightQoS1Count.Should().Be(0);
    }
}
