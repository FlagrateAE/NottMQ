using System.Net;
using System.Net.Sockets;
using System.Text;
using FluentAssertions;
using MQTTnet;
using MQTTnet.Formatter;
using NottMQ.Core.Configuration;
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
    public async Task RandomBytesPayload_ClosesClientSocket()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            ConnectTimeout = TimeSpan.FromMilliseconds(300)
        });
        await broker.StartAsync();

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = client.GetStream();

        byte[] randomBytes = new byte[256];
        new Random(42).NextBytes(randomBytes);
        await stream.WriteAsync(randomBytes);
        await stream.FlushAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        byte[] buffer = new byte[64];
        int read = await stream.ReadAsync(buffer, cts.Token);

        read.Should().Be(0);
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
