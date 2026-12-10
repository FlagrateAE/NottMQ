using NottMQ.Protocol.Primitives;

namespace NottMQ.Protocol.Packets;

/// <summary>
/// MQTT UNSUBACK packet (OASIS MQTT v3.1.1, section 3.11).
/// </summary>
public sealed record UnsubAckPacket : MqttPacket
{
    public override PacketType PacketType => PacketType.UnsubAck;

    public required PacketId PacketId { get; init; }
}
