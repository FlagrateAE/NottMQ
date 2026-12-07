using NottMQ.Protocol.Packets;

namespace NottMQ.Core.Abstractions;

/// <summary>
/// Transport-agnostic abstraction over a connected MQTT client.
/// </summary>
public interface IClientConnection : IAsyncDisposable
{
    string ConnectionId { get; }

    /// <summary>
    /// Serializes and sends a control packet to the client.
    /// Safe to call from any thread; calls after <see cref="CloseAsync"/> are silently discarded.
    /// </summary>
    ValueTask SendAsync(MqttPacket packet, CancellationToken cancellationToken = default);

    /// <summary>
    /// Closes the underlying connection. Safe to call multiple times.
    /// </summary>
    ValueTask CloseAsync(string reason, CancellationToken cancellationToken = default);
}
