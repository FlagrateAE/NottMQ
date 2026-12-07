namespace NottMQ.Protocol.Primitives;

/// <summary>
/// Represents a validated non-zero 16-bit MQTT Packet Identifier ([MQTT-2.3.1-1]).
/// </summary>
public readonly record struct PacketId
{
    private PacketId(ushort value)
    {
        Value = value;
    }

    public ushort Value { get; }

    public static bool TryCreate(ushort value, out PacketId packetId)
    {
        if (value == 0)
        {
            packetId = default;
            return false;
        }

        packetId = new PacketId(value);
        return true;
    }

    public static PacketId Parse(ushort value)
    {
        if (!TryCreate(value, out PacketId packetId))
        {
            throw new ArgumentOutOfRangeException(nameof(value), value, "[MQTT-2.3.1-1] Packet Identifier MUST be non-zero.");
        }

        return packetId;
    }

    public override string ToString() => Value.ToString();
}
