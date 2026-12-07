using NottMQ.Protocol.Primitives;

namespace NottMQ.Protocol.Packets;

/// <summary>
/// MQTT PUBLISH packet (OASIS MQTT v3.1.1, section 3.3).
/// </summary>
public sealed record PublishPacket : MqttPacket
{
    private PublishPacket(
        TopicName topic,
        MqttQoS qualityOfService,
        PacketId? packetId,
        bool duplicate,
        bool retain,
        ReadOnlyMemory<byte> payload)
    {
        Topic = topic;
        QualityOfService = qualityOfService;
        PacketId = packetId;
        Duplicate = duplicate;
        Retain = retain;
        Payload = payload;
    }

    public override PacketType PacketType => PacketType.Publish;

    public TopicName Topic { get; }
    public MqttQoS QualityOfService { get; }
    public PacketId? PacketId { get; }
    public bool Duplicate { get; }
    public bool Retain { get; }
    public ReadOnlyMemory<byte> Payload { get; }

    public static PublishPacket CreateQoS0(
        TopicName topic,
        ReadOnlyMemory<byte> payload = default,
        bool retain = false)
    {
        ArgumentNullException.ThrowIfNull(topic);
        return new PublishPacket(topic, MqttQoS.AtMostOnce, packetId: null, duplicate: false, retain, payload);
    }

    public static PublishPacket CreateQoS1(
        TopicName topic,
        PacketId packetId,
        ReadOnlyMemory<byte> payload = default,
        bool duplicate = false,
        bool retain = false)
    {
        ArgumentNullException.ThrowIfNull(topic);
        return new PublishPacket(topic, MqttQoS.AtLeastOnce, packetId, duplicate, retain, payload);
    }

    public bool Equals(PublishPacket? other)
    {
        if (ReferenceEquals(null, other)) return false;
        if (ReferenceEquals(this, other)) return true;

        return Topic.Equals(other.Topic) &&
               PacketId == other.PacketId &&
               QualityOfService == other.QualityOfService &&
               Duplicate == other.Duplicate &&
               Retain == other.Retain &&
               Payload.Span.SequenceEqual(other.Payload.Span);
    }

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Topic);
        hash.Add(PacketId);
        hash.Add((int)QualityOfService);
        hash.Add(Duplicate);
        hash.Add(Retain);
        hash.Add(Payload.Length);
        if (Payload.Length > 0)
        {
            hash.Add(Payload.Span[0]);
        }
        return hash.ToHashCode();
    }
}
