using NottMQ.Protocol.Packets;

namespace NottMQ.Core.Abstractions;

/// <summary>
/// Transport-agnostic abstraction over a connected MQTT client.
/// </summary>
public interface IClientConnection : IAsyncDisposable
{
    string ConnectionId { get; }

    /// <summary>
    /// Enqueues a control packet for asynchronous serialization and transmission to the client.
    /// Safe to call from any thread; calls after <see cref="CloseAsync"/> are silently discarded,
    /// and QoS 0 PUBLISH packets may be dropped when the outbound queue is full.
    /// </summary>
    ValueTask SendAsync(MqttPacket packet, CancellationToken cancellationToken = default);

    /// <summary>
    /// Closes the underlying connection. Safe to call multiple times.
    /// </summary>
    ValueTask CloseAsync(string reason, CancellationToken cancellationToken = default);
}
