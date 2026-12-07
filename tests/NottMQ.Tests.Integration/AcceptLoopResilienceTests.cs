using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using FluentAssertions;
using MQTTnet;
using MQTTnet.Formatter;
using NottMQ.Core.Configuration;
using NottMQ.Server;

namespace NottMQ.Tests.Integration;

public sealed class LinuxOnlyFactAttribute : FactAttribute
{
    public LinuxOnlyFactAttribute()
    {
        if (!OperatingSystem.IsLinux())
        {
            Skip = "Lowers RLIMIT_NOFILE to make accept() fail with EMFILE; Linux only.";
        }
    }
}

[CollectionDefinition(nameof(FileDescriptorLimitCollection), DisableParallelization = true)]
public sealed class FileDescriptorLimitCollection;

[Collection(nameof(FileDescriptorLimitCollection))]
public class AcceptLoopResilienceTests
{
    private const int RlimitNofile = 7;

    [StructLayout(LayoutKind.Sequential)]
    private struct RLimit
    {
        public ulong Soft;
        public ulong Hard;
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int getrlimit(int resource, out RLimit limit);

    [DllImport("libc", SetLastError = true)]
    private static extern int setrlimit(int resource, ref RLimit limit);

    // Hypothesis test H9: one failed accept() (EMFILE) must not stop the accept loop permanently.
    [LinuxOnlyFact]
    public async Task AcceptFails_WhileDescriptorsAreExhausted_LaterClientStillGetsConnAck()
    {
        await using var broker = new NottMQBroker(new BrokerOptions
        {
            Host = IPAddress.Loopback,
            Port = 0
        });
        await broker.StartAsync();

        (await TryConnectAsync(broker.Port, "h9-before")).Should().Be("Success");

        getrlimit(RlimitNofile, out RLimit original).Should().Be(0);
        var fillers = new List<Socket>();
        Socket? trigger = null;
        FileStream reserve = File.OpenRead("/dev/null");
        try
        {
            int highestOpenDescriptor = Directory.GetFileSystemEntries("/proc/self/fd")
                .Select(path => int.Parse(Path.GetFileName(path)))
                .Max();
            var lowered = new RLimit
            {
                Soft = Math.Min((ulong)highestOpenDescriptor + 64, original.Soft),
                Hard = original.Hard
            };
            setrlimit(RlimitNofile, ref lowered).Should().Be(0);

            while (true)
            {
                Socket socket;
                try
                {
                    socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                }
                catch (SocketException)
                {
                    break;
                }

                fillers.Add(socket);
                socket.Connect(IPAddress.Loopback, broker.Port);
            }

            reserve.Dispose();
            trigger = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            trigger.Connect(IPAddress.Loopback, broker.Port);
            await Task.Delay(500);
        }
        finally
        {
            setrlimit(RlimitNofile, ref original);
            reserve.Dispose();
            trigger?.Dispose();
            foreach (Socket socket in fillers)
            {
                socket.Dispose();
            }
        }

        fillers.Should().NotBeEmpty("the test must reach the descriptor limit");
        await Task.Delay(500);

        string after = await TryConnectAsync(broker.Port, "h9-after");
        after.Should().Be("Success");
    }

    private static async Task<string> TryConnectAsync(int port, string clientId)
    {
        var factory = new MqttClientFactory();
        using var client = factory.CreateMqttClient();
        var options = new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", port)
            .WithProtocolVersion(MqttProtocolVersion.V311)
            .WithClientId(clientId)
            .WithTimeout(TimeSpan.FromSeconds(5))
            .Build();
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            MqttClientConnectResult result = await client.ConnectAsync(options, cts.Token);
            await client.DisconnectAsync();
            return result.ResultCode.ToString();
        }
        catch (Exception ex)
        {
            return $"no CONNACK within 5 s ({ex.GetType().Name}: {ex.Message})";
        }
    }
}
