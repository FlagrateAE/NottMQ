using NottMQ.Protocol.Primitives;

namespace NottMQ.Protocol.Packets;

/// <summary>
/// MQTT UNSUBSCRIBE packet (OASIS MQTT v3.1.1, section 3.10).
/// </summary>
public sealed record UnsubscribePacket : MqttPacket
{
    public override PacketType PacketType => PacketType.Unsubscribe;

    public required PacketId PacketId { get; init; }
    public IReadOnlyList<TopicFilter> Filters { get; init; } = Array.Empty<TopicFilter>();

    // Custom value equality for test assertions and round-trip checks.
    public bool Equals(UnsubscribePacket? other)
    {
        if (ReferenceEquals(null, other)) return false;
        if (ReferenceEquals(this, other)) return true;

        return PacketId == other.PacketId &&
               Filters.SequenceEqual(other.Filters);
    }

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(PacketId);
        hash.Add(Filters.Count);
        return hash.ToHashCode();
    }
}
