using System.Buffers;
using System.Net;
using System.Net.Sockets;
using FluentAssertions;
using MQTTnet;
using MQTTnet.Formatter;
using NottMQ.Core.Configuration;
using NottMQ.Protocol.Codecs;
using NottMQ.Protocol.Packets;
using NottMQ.Server;

namespace NottMQ.Tests.Integration;

public class ConnectLifecycleTests
{
    [Fact]
    public async Task Connect_ValidClient_ReturnsConnAckAccepted()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0
        });
        await broker.StartAsync();

        var factory = new MqttClientFactory();
        using var client = factory.CreateMqttClient();
        var options = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("it-connect-1")
            .Build();

        MqttClientConnectResult result = await client.ConnectAsync(options);

        result.ResultCode.Should().Be(MqttClientConnectResultCode.Success);
        result.IsSessionPresent.Should().BeFalse();
        client.IsConnected.Should().BeTrue();

        await client.DisconnectAsync();
    }

    [Fact]
    public async Task KeepAlive_ActiveSession_PingReqKeepsClientConnected()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            KeepAliveCheckInterval = TimeSpan.FromMilliseconds(50)
        });
        await broker.StartAsync();

        var factory = new MqttClientFactory();
        using var client = factory.CreateMqttClient();
        var options = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("it-keepalive-1")
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(1))
            .Build();

        await client.ConnectAsync(options);
        await Task.Delay(TimeSpan.FromSeconds(2.2));

        client.IsConnected.Should().BeTrue();
        await client.DisconnectAsync();
    }

    [Fact]
    public async Task Disconnect_CleanDisconnect_RemovesSession()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0
        });
        await broker.StartAsync();

        var factory = new MqttClientFactory();
        using var client = factory.CreateMqttClient();
        var options = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("it-disconnect-1")
            .Build();

        await client.ConnectAsync(options);
        broker.SessionManager.ActiveSessionCount.Should().Be(1);

        await client.DisconnectAsync();

        await WaitUntilAsync(() => broker.SessionManager.ActiveSessionCount == 0, TimeSpan.FromSeconds(2));
        broker.SessionManager.ActiveSessionCount.Should().Be(0);
    }

    [Fact]
    public async Task SessionTakeover_SameClientId_DisconnectsPreviousClient()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0
        });
        await broker.StartAsync();

        var factory = new MqttClientFactory();
        using var client1 = factory.CreateMqttClient();
        using var client2 = factory.CreateMqttClient();

        MqttClientOptions options = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("shared-client-id")
            .Build();

        await client1.ConnectAsync(options);
        await client2.ConnectAsync(options);

        await WaitUntilAsync(() => !client1.IsConnected, TimeSpan.FromSeconds(2));

        client1.IsConnected.Should().BeFalse();
        client2.IsConnected.Should().BeTrue();
        broker.SessionManager.ActiveSessionCount.Should().Be(1);

        await client2.DisconnectAsync();
    }

    [Fact]
    public async Task KeepAliveTimeout_SilentRawClient_ClosesConnection()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            KeepAliveCheckInterval = TimeSpan.FromMilliseconds(50)
        });
        await broker.StartAsync();

        using var rawClient = new TcpClient();
        await rawClient.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = rawClient.GetStream();

        var buffer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(new ConnectPacket
        {
            ClientId = "silent-raw-client",
            CleanSession = true,
            KeepAliveSeconds = 1
        }, buffer);

        await stream.WriteAsync(buffer.WrittenMemory);
        await stream.FlushAsync();

        byte[] connAck = new byte[4];
        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(4));
        int connAckBytes = await stream.ReadAsync(connAck, readCts.Token);
        connAckBytes.Should().Be(4);

        // Stay silent past 1.5 * 1s; broker should close the connection.
        byte[] probe = new byte[1];
        int bytesRead = await stream.ReadAsync(probe, readCts.Token);
        bytesRead.Should().Be(0);
    }

    // Hypothesis test H1: [MQTT-3.1.2-2] unsupported Protocol Level gets CONNACK 0x01, then close.
    [Fact]
    public async Task Connect_UnsupportedProtocolLevel_RespondsWithConnAck0x01ThenCloses()
    {
        await using var broker = new NottMQBroker(new BrokerOptions { Host = IPAddress.Loopback, Port = 0 });
        await broker.StartAsync();

        using var rawClient = new TcpClient();
        await rawClient.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = rawClient.GetStream();

        byte[] connect =
        [
            0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
            0x03, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'h', (byte)'1'
        ];
        await stream.WriteAsync(connect);
        await stream.FlushAsync();

        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(4));
        byte[] reply = new byte[8];
        int total = 0;
        while (true)
        {
            int read = await stream.ReadAsync(reply.AsMemory(total), readCts.Token);
            if (read == 0) break;
            total += read;
        }

        reply[..total].Should().Equal(0x20, 0x02, 0x00, 0x01);
    }

    // Hypothesis test H2: OASIS 3.1.3.5 binary Password is accepted.
    [Fact]
    public async Task Connect_BinaryPassword_IsAccepted()
    {
        await using var broker = new NottMQBroker(new BrokerOptions { Host = IPAddress.Loopback, Port = 0 });
        await broker.StartAsync();

        var factory = new MqttClientFactory();
        using var client = factory.CreateMqttClient();
        var options = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", broker.Port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId("it-binary-password")
            .WithCredentials("device", new byte[] { 0xFF, 0xFE, 0x00, 0x01 })
            .Build();

        MqttClientConnectResult result = await client.ConnectAsync(options);

        result.ResultCode.Should().Be(MqttClientConnectResultCode.Success);
        await client.DisconnectAsync();
    }

    // Check test for Sabotage 6: two packets arriving in one TCP write are both answered.
    [Fact]
    public async Task ConnectAndPingReqInOneWrite_BothAreAnswered()
    {
        await using var broker = new NottMQBroker(new BrokerOptions { Host = IPAddress.Loopback, Port = 0 });
        await broker.StartAsync();

        using var rawClient = new TcpClient();
        await rawClient.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = rawClient.GetStream();

        byte[] bytes =
        [
            0x10, 0x15, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C,
            0x00, 0x09, (byte)'p', (byte)'i', (byte)'p', (byte)'e', (byte)'l', (byte)'i', (byte)'n', (byte)'e', (byte)'d',
            0xC0, 0x00
        ];
        await stream.WriteAsync(bytes);
        await stream.FlushAsync();

        byte[] reply = new byte[6];
        int total = 0;
        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        while (total < reply.Length)
        {
            total += await stream.ReadAsync(reply.AsMemory(total), readCts.Token);
        }

        reply.Should().Equal(0x20, 0x02, 0x00, 0x00, 0xD0, 0x00);
    }

    // Check test for Sabotage 15: a silent socket is closed after ConnectTimeout.
    [Fact]
    public async Task SilentSocket_IsClosedAfterConnectTimeout()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            ConnectTimeout = TimeSpan.FromMilliseconds(300)
        });
        await broker.StartAsync();

        using var rawClient = new TcpClient();
        await rawClient.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = rawClient.GetStream();

        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        int bytesRead = await stream.ReadAsync(new byte[1], readCts.Token);

        bytesRead.Should().Be(0);
    }

    [Fact]
    public async Task Broker_StartTwiceThrows_AndStopWithoutStartOrWithActiveClient_CompletesCleanly()
    {
        await using var unstarted = new NottMQBroker(new BrokerOptions { Host = IPAddress.Loopback, Port = 0 });
        await unstarted.StopAsync();

        await using var broker = new NottMQBroker(new BrokerOptions { Host = IPAddress.Loopback, Port = 0 });
        await broker.StartAsync();

        Func<Task> secondStart = async () => await broker.StartAsync();
        await secondStart.Should().ThrowAsync<InvalidOperationException>();

        IMqttClient client = new MqttClientFactory().CreateMqttClient();
        await client.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer(IPAddress.Loopback.ToString(), broker.Port)
            .WithClientId("active-during-stop")
            .Build());

        await broker.StopAsync();
        await broker.StopAsync();
    }

    [Fact]
    public async Task KeepAliveWatchdog_RespectsCustomKeepAliveMultiplier()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0,
            KeepAliveMultiplier = 3.0,
            KeepAliveCheckInterval = TimeSpan.FromMilliseconds(50)
        });
        await broker.StartAsync();

        using var rawClient = new TcpClient();
        await rawClient.ConnectAsync(IPAddress.Loopback, broker.Port);
        await using NetworkStream stream = rawClient.GetStream();

        // CONNECT with KeepAlive = 1 second. With multiplier 3.0, timeout is 3.0s (not default 1.5s).
        byte[] connect =
        [
            0x10, 0x10, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x01,
            0x00, 0x04, (byte)'m', (byte)'u', (byte)'l', (byte)'t'
        ];
        await stream.WriteAsync(connect);
        await stream.FlushAsync();

        byte[] connAck = new byte[4];
        using var connAckCts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        await stream.ReadExactlyAsync(connAck, connAckCts.Token);
        connAck.Should().Equal(0x20, 0x02, 0x00, 0x00);

        // Wait 2.0s (past default 1.5x, still below custom 3.0x) and verify PINGREQ still succeeds.
        await Task.Delay(TimeSpan.FromMilliseconds(2000));
        await stream.WriteAsync(new byte[] { 0xC0, 0x00 });
        await stream.FlushAsync();

        byte[] pingResp = new byte[2];
        using var pingCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await stream.ReadExactlyAsync(pingResp, pingCts.Token);
        pingResp.Should().Equal(0xD0, 0x00);

        // Now stay silent past 3.0s and verify the broker closes the connection.
        using var closeCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        int read = await stream.ReadAsync(new byte[1], closeCts.Token);
        read.Should().Be(0);
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        DateTime deadline = DateTime.UtcNow + timeout;
        while (!condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(25);
        }
    }
}
