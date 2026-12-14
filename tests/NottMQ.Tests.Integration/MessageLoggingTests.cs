using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using FluentAssertions;
using MQTTnet;
using MQTTnet.Formatter;
using MQTTnet.Protocol;
using NottMQ.Core.Configuration;
using NottMQ.Server;

namespace NottMQ.Tests.Integration;

public class MessageLoggingTests
{
    [Fact]
    public async Task Broker_WithMessageLogger_LogsConnectSubscribePublishUnsubscribeDisconnect()
    {
        var logs = new ConcurrentQueue<string>();
        await using var broker = new NottMQBroker(
            new BrokerOptions { Host = IPAddress.Loopback, Port = 0 },
            messageLogger: logs.Enqueue);
        await broker.StartAsync();

        var factory = new MqttClientFactory();
        using IMqttClient client = factory.CreateMqttClient();
        MqttClientOptions options = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("log-test-client")
            .WithCleanSession(true)
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(15))
            .Build();

        await client.ConnectAsync(options);
        await client.SubscribeAsync("nottmq/led", MqttQualityOfServiceLevel.AtLeastOnce);

        await client.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("nottmq/led")
            .WithPayload(new byte[] { 0, 255, 0 })
            .WithRetainFlag(true)
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .Build());

        await client.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("nottmq/text")
            .WithPayload("hello")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtMostOnce)
            .Build());

        await client.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("nottmq/empty")
            .WithPayload(Array.Empty<byte>())
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtMostOnce)
            .Build());

        await client.UnsubscribeAsync("nottmq/led");
        await client.DisconnectAsync();

        await WaitUntilAsync(() => logs.Any(l => l.Contains("DISCONNECT", StringComparison.Ordinal)));

        string[] lines = logs.ToArray();
        lines.Should().Contain(l =>
            l.Contains("CONNECT", StringComparison.Ordinal) &&
            l.Contains("client='log-test-client'", StringComparison.Ordinal) &&
            l.Contains("cleanSession=true", StringComparison.Ordinal) &&
            l.Contains("keepAlive=15s", StringComparison.Ordinal));

        lines.Should().Contain(l =>
            l.Contains("SUBSCRIBE", StringComparison.Ordinal) &&
            l.Contains("client='log-test-client'", StringComparison.Ordinal) &&
            l.Contains("'nottmq/led' (QoS 1)", StringComparison.Ordinal));

        lines.Should().Contain(l =>
            l.Contains("PUBLISH", StringComparison.Ordinal) &&
            l.Contains("topic='nottmq/led'", StringComparison.Ordinal) &&
            l.Contains("retain=true", StringComparison.Ordinal) &&
            l.Contains("payload=[0, 255, 0] (00 FF 00, 3B)", StringComparison.Ordinal));

        lines.Should().Contain(l =>
            l.Contains("PUBLISH", StringComparison.Ordinal) &&
            l.Contains("topic='nottmq/text'", StringComparison.Ordinal) &&
            l.Contains("payload=\"hello\" (5B)", StringComparison.Ordinal));

        lines.Should().Contain(l =>
            l.Contains("PUBLISH", StringComparison.Ordinal) &&
            l.Contains("topic='nottmq/empty'", StringComparison.Ordinal) &&
            l.Contains("payload=(empty)", StringComparison.Ordinal));

        lines.Should().Contain(l =>
            l.Contains("UNSUBSCRIBE", StringComparison.Ordinal) &&
            l.Contains("'nottmq/led'", StringComparison.Ordinal));

        lines.Should().Contain(l =>
            l.Contains("DISCONNECT", StringComparison.Ordinal) &&
            l.Contains("client='log-test-client'", StringComparison.Ordinal) &&
            !l.Contains("(unexpected)", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Broker_WithMessageLogger_SkipsPingReqAndLogsUnexpectedDisconnect()
    {
        var logs = new ConcurrentQueue<string>();
        await using var broker = new NottMQBroker(
            new BrokerOptions { Host = IPAddress.Loopback, Port = 0 },
            messageLogger: logs.Enqueue);
        await broker.StartAsync();

        using (var tcp = new TcpClient())
        {
            await tcp.ConnectAsync(IPAddress.Loopback, broker.Port);
            NetworkStream stream = tcp.GetStream();

            // CONNECT client='raw-client' CleanSession=1 KeepAlive=60
            byte[] connect =
            [
                0x10, 0x16,
                0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
                0x04, 0x02, 0x00, 0x3C,
                0x00, 0x0A, (byte)'r', (byte)'a', (byte)'w', (byte)'-', (byte)'c', (byte)'l', (byte)'i', (byte)'e', (byte)'n', (byte)'t'
            ];
            await stream.WriteAsync(connect);
            byte[] connAck = new byte[4];
            await stream.ReadExactlyAsync(connAck);

            // PINGREQ -> PINGRESP
            await stream.WriteAsync(new byte[] { 0xC0, 0x00 });
            byte[] pingResp = new byte[2];
            await stream.ReadExactlyAsync(pingResp);
            pingResp.Should().Equal(0xD0, 0x00);
        }

        await WaitUntilAsync(() => logs.Any(l => l.Contains("(unexpected)", StringComparison.Ordinal)));

        string[] lines = logs.ToArray();
        lines.Should().NotContain(l => l.Contains("PINGREQ", StringComparison.OrdinalIgnoreCase));
        lines.Should().Contain(l =>
            l.Contains("DISCONNECT", StringComparison.Ordinal) &&
            l.Contains("client='raw-client'", StringComparison.Ordinal) &&
            l.Contains("(unexpected)", StringComparison.Ordinal));
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, int timeoutMs = 2000)
    {
        DateTime deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!predicate() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20);
        }
    }
}
