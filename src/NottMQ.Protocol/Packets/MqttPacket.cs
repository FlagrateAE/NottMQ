using NottMQ.Protocol.Primitives;

namespace NottMQ.Protocol.Packets;

/// <summary>
/// Abstract base record for all MQTT control packets.
/// </summary>
public abstract record MqttPacket
{
    private protected MqttPacket()
    {
    }

    public abstract PacketType PacketType { get; }
}
