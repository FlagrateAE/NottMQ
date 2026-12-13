using System.Net;
using System.Net.Sockets;
using FluentAssertions;
using NottMQ.Core.Abstractions;
using NottMQ.Core.Configuration;
using NottMQ.Core.Routing;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Packets;
using NottMQ.Server.Network;

namespace NottMQ.Tests.Integration;

/// <summary>
/// Shared contract tests verifying that <see cref="IClientConnection"/> implementations
/// behave identically on close idempotency, send-after-close, and send with a cancelled token.
/// </summary>
public class ClientConnectionContractTests
{
    private sealed class ContractFakeConnection : IClientConnection
    {
        private int _closed;
        public string ConnectionId { get; } = "contract-fake";
        public List<MqttPacket> SentPackets { get; } = [];

        public ValueTask SendAsync(MqttPacket packet, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(packet);
            if (Volatile.Read(ref _closed) == 1)
            {
                return ValueTask.CompletedTask;
            }

            SentPackets.Add(packet);
            return ValueTask.CompletedTask;
        }

        public ValueTask CloseAsync(string reason, CancellationToken cancellationToken = default)
        {
            Interlocked.Exchange(ref _closed, 1);
            return ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync() => CloseAsync("Disposed");
    }

    [Fact]
    public async Task FakeClientConnection_SatisfiesIClientConnectionContract()
    {
        await using var conn = new ContractFakeConnection();
        await VerifyConnectionContractAsync(conn);
    }

    [Fact]
    public async Task TcpClientConnection_SatisfiesIClientConnectionContract()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;

        using var peer = new TcpClient();
        Task<TcpClient> acceptTask = listener.AcceptTcpClientAsync();
        await peer.ConnectAsync(IPAddress.Loopback, port);
        TcpClient serverClient = await acceptTask;

        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();
        await using var tcpConn = new TcpClientConnection(
            serverClient,
            sessions,
            trie,
            new BrokerOptions { ConnectTimeout = TimeSpan.FromSeconds(10) },
            retained);

        // Close via DisposeAsync ("Disposed" bypasses handler-before-connection invariant check in tests).
        await VerifyConnectionContractAsync(tcpConn, closeReason: "Disposed");
    }

    private static async Task VerifyConnectionContractAsync(IClientConnection connection, string closeReason = "Test close")
    {
        // Send with a pre-cancelled token must not throw on a non-blocking outbound path.
        using var cancelledCts = new CancellationTokenSource();
        await cancelledCts.CancelAsync();

        Func<Task> sendCancelled = async () =>
            await connection.SendAsync(PingRespPacket.Instance, cancelledCts.Token);
        await sendCancelled.Should().NotThrowAsync();

        // Double close must be idempotent and never throw.
        await connection.CloseAsync(closeReason);
        Func<Task> secondClose = async () => await connection.CloseAsync(closeReason);
        await secondClose.Should().NotThrowAsync();

        // Send after close must silently drop without throwing.
        Func<Task> sendAfterClose = async () => await connection.SendAsync(PingRespPacket.Instance);
        await sendAfterClose.Should().NotThrowAsync();
    }
}
