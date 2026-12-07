using NottMQ.Protocol.Primitives;

namespace NottMQ.Protocol.Packets;

/// <summary>
/// Represents the Last Will and Testament fields of an MQTT CONNECT packet.
/// </summary>
public sealed record MqttWill(
    TopicName Topic,
    ReadOnlyMemory<byte> Message,
    MqttQoS QoS = MqttQoS.AtMostOnce,
    bool Retain = false)
{
    public bool Equals(MqttWill? other)
    {
        if (ReferenceEquals(null, other)) return false;
        if (ReferenceEquals(this, other)) return true;

        return Topic.Equals(other.Topic) &&
               QoS == other.QoS &&
               Retain == other.Retain &&
               Message.Span.SequenceEqual(other.Message.Span);
    }

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Topic);
        hash.Add((int)QoS);
        hash.Add(Retain);
        hash.Add(Message.Length);
        return hash.ToHashCode();
    }
}

/// <summary>
/// Represents the Username and optional binary Password of an MQTT CONNECT packet (OASIS 3.1.3.5).
/// </summary>
public sealed record MqttCredentials(string Username, ReadOnlyMemory<byte>? Password = null)
{
    public bool Equals(MqttCredentials? other)
    {
        if (ReferenceEquals(null, other)) return false;
        if (ReferenceEquals(this, other)) return true;

        bool passwordEqual = (Password is null && other.Password is null) ||
                             (Password is not null && other.Password is not null &&
                              Password.Value.Span.SequenceEqual(other.Password.Value.Span));

        return string.Equals(Username, other.Username, StringComparison.Ordinal) && passwordEqual;
    }

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Username, StringComparer.Ordinal);
        hash.Add(Password?.Length);
        return hash.ToHashCode();
    }
}

/// <summary>
/// MQTT CONNECT packet (OASIS MQTT v3.1.1, section 3.1).
/// </summary>
public sealed record ConnectPacket : MqttPacket
{
    public override PacketType PacketType => PacketType.Connect;

    public string ProtocolName { get; init; } = MqttProtocolConstants.ProtocolName;
    public byte ProtocolLevel { get; init; } = MqttProtocolConstants.ProtocolLevel;
    public bool CleanSession { get; init; } = true;
    public ushort KeepAliveSeconds { get; init; } = 60;
    public string ClientId { get; init; } = string.Empty;

    public MqttWill? Will { get; init; }
    public MqttCredentials? Credentials { get; init; }
}
