using System.Buffers;
using NottMQ.Protocol.Exceptions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Protocol.Codecs;

/// <summary>
/// Encodes strongly typed MQTT control packets into their binary wire format.
/// </summary>
public static class MqttEncoder
{
    [ThreadStatic]
    private static ArrayBufferWriter<byte>? _cachedBodyWriter;

    private static ArrayBufferWriter<byte> GetOrCreateBodyWriter()
    {
        var writer = _cachedBodyWriter;
        if (writer == null)
        {
            writer = new ArrayBufferWriter<byte>(1024);
            _cachedBodyWriter = writer;
        }
        else
        {
            writer.Clear();
        }
        return writer;
    }

    /// <summary>
    /// Encodes any supported MQTT packet into the target <see cref="IBufferWriter{Byte}"/>.
    /// </summary>
    public static void Encode(MqttPacket packet, IBufferWriter<byte> writer)
    {
        ArgumentNullException.ThrowIfNull(packet);
        ArgumentNullException.ThrowIfNull(writer);

        switch (packet)
        {
            case ConnectPacket connect:
                EncodeConnect(connect, writer);
                break;
            case ConnAckPacket connAck:
                EncodeConnAck(connAck, writer);
                break;
            case PublishPacket publish:
                EncodePublish(publish, writer);
                break;
            case PubAckPacket pubAck:
                EncodePubAck(pubAck, writer);
                break;
            case SubscribePacket subscribe:
                EncodeSubscribe(subscribe, writer);
                break;
            case SubAckPacket subAck:
                EncodeSubAck(subAck, writer);
                break;
            case UnsubscribePacket unsubscribe:
                EncodeUnsubscribe(unsubscribe, writer);
                break;
            case UnsubAckPacket unsubAck:
                EncodeUnsubAck(unsubAck, writer);
                break;
            case PingReqPacket:
                EncodeHeaderOnly(PacketType.PingReq, 0, writer);
                break;
            case PingRespPacket:
                EncodeHeaderOnly(PacketType.PingResp, 0, writer);
                break;
            case DisconnectPacket:
                EncodeHeaderOnly(PacketType.Disconnect, 0, writer);
                break;
            default:
                throw new MqttProtocolException($"Unsupported packet type for encoding: {packet.GetType().Name}");
        }
    }

    // Client-side encoder (used for test and client harness support).
    public static void EncodeConnect(ConnectPacket packet, IBufferWriter<byte> writer)
    {
        if (packet.Will is { Topic: null })
        {
            throw new MqttProtocolException("[MQTT-3.1.2-9] Will Topic MUST NOT be null when Will Flag is set.");
        }

        var bodyWriter = GetOrCreateBodyWriter();

        // Variable Header
        MqttPrimitives.WriteString(bodyWriter, packet.ProtocolName);
        Span<byte> protoLevel = bodyWriter.GetSpan(1);
        protoLevel[0] = packet.ProtocolLevel;
        bodyWriter.Advance(1);

        // Connect Flags
        ConnectFlags flags = ConnectFlags.None;
        if (packet.CleanSession) flags |= ConnectFlags.CleanSession;
        if (packet.Will is { } will)
        {
            if (will.QoS > MqttQoS.ExactlyOnce)
            {
                throw new MqttProtocolException($"[MQTT-3.1.2-14] Will QoS MUST NOT be {(int)will.QoS}.");
            }

            flags |= ConnectFlags.WillFlag;
            flags |= (ConnectFlags)(((byte)will.QoS & 0x03) << 3);
            if (will.Retain) flags |= ConnectFlags.WillRetain;
        }
        if (packet.Credentials is { } creds)
        {
            flags |= ConnectFlags.UserNameFlag;
            if (creds.Password is not null)
            {
                flags |= ConnectFlags.PasswordFlag;
            }
        }

        Span<byte> flagSpan = bodyWriter.GetSpan(1);
        flagSpan[0] = (byte)flags;
        bodyWriter.Advance(1);

        MqttPrimitives.WriteUInt16(bodyWriter, packet.KeepAliveSeconds);

        // Payload
        MqttPrimitives.WriteString(bodyWriter, packet.ClientId);
        if (packet.Will is { } willPayload)
        {
            MqttPrimitives.WriteString(bodyWriter, willPayload.Topic.Value);
            MqttPrimitives.WriteBinary(bodyWriter, willPayload.Message.Span);
        }
        if (packet.Credentials is { } credPayload)
        {
            MqttPrimitives.WriteString(bodyWriter, credPayload.Username);
            if (credPayload.Password is { } passwordBytes)
            {
                MqttPrimitives.WriteBinary(bodyWriter, passwordBytes.Span);
            }
        }

        WritePacket(PacketType.Connect, 0x00, bodyWriter.WrittenSpan, writer);
    }

    public static void EncodeConnAck(ConnAckPacket packet, IBufferWriter<byte> writer)
    {
        if (!Enum.IsDefined(packet.ReturnCode))
        {
            throw new MqttProtocolException($"[MQTT-3.2.2-3] Invalid CONNACK return code: 0x{(byte)packet.ReturnCode:X2}.");
        }

        if (packet.ReturnCode != ConnectReturnCode.Accepted && packet.SessionPresent)
        {
            throw new MqttProtocolException("[MQTT-3.2.2-4] If a server sends a CONNACK packet containing a non-zero return code it MUST set Session Present to 0.");
        }

        Span<byte> body = stackalloc byte[2];
        body[0] = packet.SessionPresent ? (byte)0x01 : (byte)0x00;
        body[1] = (byte)packet.ReturnCode;

        WritePacket(PacketType.ConnAck, 0x00, body, writer);
    }

    public static void EncodePublish(PublishPacket packet, IBufferWriter<byte> writer)
    {
        if (!Enum.IsDefined(packet.QualityOfService))
        {
            throw new MqttProtocolException($"Invalid QoS {(byte)packet.QualityOfService} in PUBLISH.");
        }

        PublishFlags flags = PublishFlags.None;
        if (packet.Duplicate) flags |= PublishFlags.Duplicate;
        flags |= (PublishFlags)(((byte)packet.QualityOfService & 0x03) << 1);
        if (packet.Retain) flags |= PublishFlags.Retain;

        var bodyWriter = GetOrCreateBodyWriter();

        // Variable Header: Topic Name
        MqttPrimitives.WriteString(bodyWriter, packet.Topic.Value);

        // Packet Identifier (if QoS > 0)
        if (packet.QualityOfService > MqttQoS.AtMostOnce)
        {
            PacketId packetId = packet.PacketId!.Value;
            EnsureValidPacketId(packetId);
            MqttPrimitives.WriteUInt16(bodyWriter, packetId.Value);
        }

        // Payload
        if (!packet.Payload.IsEmpty)
        {
            bodyWriter.Write(packet.Payload.Span);
        }

        WritePacket(PacketType.Publish, (byte)flags, bodyWriter.WrittenSpan, writer);
    }

    public static void EncodePubAck(PubAckPacket packet, IBufferWriter<byte> writer)
    {
        EnsureValidPacketId(packet.PacketId);
        Span<byte> body = stackalloc byte[2];
        System.Buffers.Binary.BinaryPrimitives.WriteUInt16BigEndian(body, packet.PacketId.Value);
        WritePacket(PacketType.PubAck, 0x00, body, writer);
    }

    // Client-side encoder (used for test and client harness support).
    public static void EncodeSubscribe(SubscribePacket packet, IBufferWriter<byte> writer)
    {
        if (packet.Subscriptions == null || packet.Subscriptions.Count == 0)
        {
            throw new MqttProtocolException("[MQTT-3.8.3-3] The payload of a SUBSCRIBE packet MUST contain at least one Topic Filter / QoS pair.");
        }

        EnsureValidPacketId(packet.PacketId);
        var bodyWriter = GetOrCreateBodyWriter();
        MqttPrimitives.WriteUInt16(bodyWriter, packet.PacketId.Value);

        foreach (var sub in packet.Subscriptions)
        {
            if (sub.TopicFilter is null)
            {
                throw new MqttProtocolException("[MQTT-3.8.3-3] SUBSCRIBE topic filter MUST NOT be null.");
            }

            if (!Enum.IsDefined(sub.RequestedQoS))
            {
                throw new MqttProtocolException($"Invalid QoS {(byte)sub.RequestedQoS} in SUBSCRIBE.");
            }

            MqttPrimitives.WriteString(bodyWriter, sub.TopicFilter.Value);
            Span<byte> qosSpan = bodyWriter.GetSpan(1);
            qosSpan[0] = (byte)sub.RequestedQoS;
            bodyWriter.Advance(1);
        }

        // [MQTT-3.8.1-1] Reserved flags MUST be 0010 (0x02)
        WritePacket(PacketType.Subscribe, 0x02, bodyWriter.WrittenSpan, writer);
    }

    public static void EncodeSubAck(SubAckPacket packet, IBufferWriter<byte> writer)
    {
        if (packet.ReturnCodes == null || packet.ReturnCodes.Count == 0)
        {
            throw new MqttProtocolException("SUBACK must contain at least one return code.");
        }

        EnsureValidPacketId(packet.PacketId);
        var bodyWriter = GetOrCreateBodyWriter();
        MqttPrimitives.WriteUInt16(bodyWriter, packet.PacketId.Value);

        foreach (var code in packet.ReturnCodes)
        {
            if (!Enum.IsDefined(code))
            {
                throw new MqttProtocolException($"[MQTT-3.9.3-2] Invalid SUBACK return code: 0x{(byte)code:X2}.");
            }

            Span<byte> codeSpan = bodyWriter.GetSpan(1);
            codeSpan[0] = (byte)code;
            bodyWriter.Advance(1);
        }

        WritePacket(PacketType.SubAck, 0x00, bodyWriter.WrittenSpan, writer);
    }

    // Client-side encoder (used for test and client harness support).
    public static void EncodeUnsubscribe(UnsubscribePacket packet, IBufferWriter<byte> writer)
    {
        if (packet.Filters == null || packet.Filters.Count == 0)
        {
            throw new MqttProtocolException("[MQTT-3.10.3-2] The payload of an UNSUBSCRIBE packet MUST contain at least one Topic Filter.");
        }

        EnsureValidPacketId(packet.PacketId);
        var bodyWriter = GetOrCreateBodyWriter();
        MqttPrimitives.WriteUInt16(bodyWriter, packet.PacketId.Value);

        foreach (var filter in packet.Filters)
        {
            if (filter is null)
            {
                throw new MqttProtocolException("[MQTT-3.10.3-2] UNSUBSCRIBE topic filter MUST NOT be null.");
            }

            MqttPrimitives.WriteString(bodyWriter, filter.Value);
        }

        // [MQTT-3.10.1-1] Reserved flags MUST be 0010 (0x02)
        WritePacket(PacketType.Unsubscribe, 0x02, bodyWriter.WrittenSpan, writer);
    }

    public static void EncodeUnsubAck(UnsubAckPacket packet, IBufferWriter<byte> writer)
    {
        EnsureValidPacketId(packet.PacketId);
        Span<byte> body = stackalloc byte[2];
        System.Buffers.Binary.BinaryPrimitives.WriteUInt16BigEndian(body, packet.PacketId.Value);
        WritePacket(PacketType.UnsubAck, 0x00, body, writer);
    }

    private static void EnsureValidPacketId(PacketId packetId)
    {
        if (packetId.Value == 0)
        {
            throw new MqttProtocolException("[MQTT-2.3.1-1] Packet Identifier MUST be non-zero.");
        }
    }

    private static void EncodeHeaderOnly(PacketType type, byte flags, IBufferWriter<byte> writer)
    {
        WritePacket(type, flags, ReadOnlySpan<byte>.Empty, writer);
    }

    private static void WritePacket(PacketType type, byte flags, ReadOnlySpan<byte> body, IBufferWriter<byte> writer)
    {
        const int MaxRemainingLength = 268_435_455;
        if (body.Length > MaxRemainingLength)
        {
            throw new MqttProtocolException($"Packet body length {body.Length} exceeds MQTT maximum ({MaxRemainingLength} bytes).");
        }

        byte firstByte = (byte)(((byte)type << 4) | (flags & 0x0F));
        Span<byte> headerByteSpan = writer.GetSpan(1);
        headerByteSpan[0] = firstByte;
        writer.Advance(1);

        MqttRemainingLength.Write(writer, body.Length);

        if (!body.IsEmpty)
        {
            writer.Write(body);
        }
    }
}
