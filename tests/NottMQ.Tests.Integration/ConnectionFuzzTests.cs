using System.Net;
using System.Net.Sockets;
using System.Text;
using FluentAssertions;
using MQTTnet;
using MQTTnet.Formatter;
using NottMQ.Core.Configuration;
using NottMQ.Protocol.Codecs;
using NottMQ.Protocol.Packets;
using NottMQ.Server;

namespace NottMQ.Tests.Integration;

public class ConnectionFuzzTests
{
    [Fact]
    public async Task HttpGetPayload_ClosesClientSocketImmediatelyWithoutTimeout()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            ConnectTimeout = TimeSpan.FromSeconds(30)
        });
        await broker.StartAsync();

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = client.GetStream();

        // > 71 bytes so 'G' (0x47) + 'E' (0x45 = 69) triggers full decode rejection rather than ConnectTimeout.
        byte[] httpPayload = "GET / HTTP/1.1\r\nHost: localhost\r\nUser-Agent: nottmq-fuzz-probe-1234567890\r\n\r\n"u8.ToArray();
        await stream.WriteAsync(httpPayload);
        await stream.FlushAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        byte[] buffer = new byte[64];
        int read = await stream.ReadAsync(buffer, cts.Token);

        read.Should().Be(0);
        await AssertBrokerHealthyViaPingAsync(broker.Port);
    }

    [Fact]
    public async Task ShortHttpGetPayload_ClosesClientSocketImmediatelyWithoutTimeout()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            ConnectTimeout = TimeSpan.FromSeconds(30)
        });
        await broker.StartAsync();

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = client.GetStream();

        byte[] shortHttpPayload = "GET / HTTP/1.1\r\n\r\n"u8.ToArray();
        await stream.WriteAsync(shortHttpPayload);
        await stream.FlushAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        byte[] buffer = new byte[64];
        int read = await stream.ReadAsync(buffer, cts.Token);

        read.Should().Be(0);
        await AssertBrokerHealthyViaPingAsync(broker.Port);
    }

    [Theory]
    [InlineData(42)]
    [InlineData(1337)]
    [InlineData(2026)]
    [InlineData(7777)]
    [InlineData(99999)]
    public async Task RandomBytesPayload_ClosesClientSocket(int seed)
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            ConnectTimeout = TimeSpan.FromSeconds(10)
        });
        await broker.StartAsync();

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = client.GetStream();

        byte[] randomBytes = new byte[256];
        new Random(seed).NextBytes(randomBytes);
        // Ensure the first byte is not a valid CONNECT (0x10) so the payload is guaranteed malformed.
        if (randomBytes[0] == 0x10)
        {
            randomBytes[0] = 0x11;
        }

        await stream.WriteAsync(randomBytes);
        await stream.FlushAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        byte[] buffer = new byte[64];
        int read = await stream.ReadAsync(buffer, cts.Token);

        read.Should().Be(0);
        await AssertBrokerHealthyViaPingAsync(broker.Port);
    }

    [Fact]
    public async Task TruncatedLargeRemainingLength_DoesNotCrashAndAllowsSubsequentClient()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0
        });
        await broker.StartAsync();

        using (var malformedClient = new TcpClient())
        {
            await malformedClient.ConnectAsync(IPAddress.Loopback, broker.Port);
            await using NetworkStream stream = malformedClient.GetStream();
            // CONNECT fixed header + 2 bytes of multi-byte RemainingLength, then abrupt close.
            await stream.WriteAsync(new byte[] { 0x10, 0xFF });
            await stream.FlushAsync();
        }

        var factory = new MqttClientFactory();
        using var validClient = factory.CreateMqttClient();
        var options = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("valid-after-fuzz")
            .Build();

        var result = await validClient.ConnectAsync(options);

        result.ResultCode.Should().Be(MqttClientConnectResultCode.Success);
        await validClient.DisconnectAsync();
        await AssertBrokerHealthyViaPingAsync(broker.Port);
    }

    [Fact]
    public async Task PipelinedPackets_TotalExceedsMaxPacketSize_EachPacketWithinLimit_AllAnswered()
    {
        const int maxPacketSize = 512;
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            MaxPacketSize = maxPacketSize
        });
        await broker.StartAsync();

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = client.GetStream();

        var writer = new System.Buffers.ArrayBufferWriter<byte>();
        MqttEncoder.Encode(new ConnectPacket { ClientId = "pipelined-size-ok" }, writer);
        MqttEncoder.Encode(
            PublishPacket.CreateQoS0(
                NottMQ.Protocol.Primitives.TopicName.Parse("t"),
                new byte[maxPacketSize - 20]),
            writer);
        const int pingCount = 25;
        for (int i = 0; i < pingCount; i++)
        {
            MqttEncoder.Encode(PingReqPacket.Instance, writer);
        }

        // Total write > MaxPacketSize, while every individual packet <= MaxPacketSize.
        writer.WrittenCount.Should().BeGreaterThan(maxPacketSize);
        await stream.WriteAsync(writer.WrittenMemory);
        await stream.FlushAsync();

        // Expect CONNACK (4 bytes) + 25 PINGRESPs (50 bytes) = 54 bytes.
        byte[] reply = new byte[4 + pingCount * 2];
        int total = 0;
        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        while (total < reply.Length)
        {
            int read = await stream.ReadAsync(reply.AsMemory(total), readCts.Token);
            if (read == 0) break;
            total += read;
        }

        total.Should().Be(reply.Length);
        reply[..4].Should().Equal(0x20, 0x02, 0x00, 0x00);
        for (int i = 0; i < pingCount; i++)
        {
            reply[4 + i * 2].Should().Be(0xD0);
            reply[4 + i * 2 + 1].Should().Be(0x00);
        }

        await AssertBrokerHealthyViaPingAsync(broker.Port);
    }

    [Fact]
    public async Task OversizedPacketHeader_ClosesConnectionImmediatelyWithoutBufferingBody()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            MaxPacketSize = 1024,
            ConnectTimeout = TimeSpan.FromSeconds(30)
        });
        await broker.StartAsync();

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = client.GetStream();

        // PUBLISH with Remaining Length = 268,435,455, no body sent.
        await stream.WriteAsync(new byte[] { 0x30, 0xFF, 0xFF, 0xFF, 0x7F });
        await stream.FlushAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        byte[] buffer = new byte[16];
        int read = await stream.ReadAsync(buffer, cts.Token);

        read.Should().Be(0);
        await AssertBrokerHealthyViaPingAsync(broker.Port);
    }

    [Fact]
    public async Task OversizedPublishAfterConnect_ClosesConnectionImmediately()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            MaxPacketSize = 512,
            ConnectTimeout = TimeSpan.FromSeconds(30)
        });
        await broker.StartAsync();

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = client.GetStream();

        byte[] connect =
        [
            0x10, 0x10, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C,
            0x00, 0x04, (byte)'o', (byte)'v', (byte)'e', (byte)'r'
        ];
        await stream.WriteAsync(connect);
        await stream.FlushAsync();

        byte[] connAck = new byte[4];
        using var connAckCts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        await stream.ReadExactlyAsync(connAck, connAckCts.Token);
        connAck.Should().Equal(0x20, 0x02, 0x00, 0x00);

        // Send a post-CONNECT PUBLISH whose total size (604 bytes) exceeds MaxPacketSize (512).
        byte[] oversizedPublish = new byte[604];
        oversizedPublish[0] = 0x30;
        oversizedPublish[1] = 0xD9; // Remaining Length = 601 (0xD9, 0x04)
        oversizedPublish[2] = 0x04;
        oversizedPublish[3] = 0x00;
        oversizedPublish[4] = 0x01;
        oversizedPublish[5] = (byte)'t';
        await stream.WriteAsync(oversizedPublish);
        await stream.FlushAsync();

        using var closeCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        byte[] probe = new byte[16];
        int read = await stream.ReadAsync(probe, closeCts.Token);

        read.Should().Be(0);
        await AssertBrokerHealthyViaPingAsync(broker.Port);
    }

    private static async Task AssertBrokerHealthyViaPingAsync(int port)
    {
        using var rawClient = new TcpClient();
        await rawClient.ConnectAsync(IPAddress.Loopback, port);
        await using NetworkStream stream = rawClient.GetStream();

        byte[] connectAndPing =
        [
            0x10, 0x12, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C,
            0x00, 0x06, (byte)'h', (byte)'e', (byte)'a', (byte)'l', (byte)'t', (byte)'h',
            0xC0, 0x00
        ];
        await stream.WriteAsync(connectAndPing);
        await stream.FlushAsync();

        byte[] reply = new byte[6];
        int total = 0;
        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        while (total < reply.Length)
        {
            int read = await stream.ReadAsync(reply.AsMemory(total), readCts.Token);
            if (read == 0) break;
            total += read;
        }

        reply[..total].Should().Equal(0x20, 0x02, 0x00, 0x00, 0xD0, 0x00);
    }
}
