using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using NottMQ.Protocol.Exceptions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Protocol.Codecs;

/// <summary>
/// Decodes MQTT control packets from continuous byte sequences (<see cref="ReadOnlySequence{Byte}"/>).
/// Supports handling incomplete network frames gracefully.
/// </summary>
public static class MqttDecoder
{
    /// <summary>
    /// Attempts to decode a single MQTT packet from the provided sequence buffer,
    /// advancing the buffer if successful.
    /// </summary>
    /// <returns>
    /// <see langword="true"/> when a complete packet was decoded and <paramref name="buffer"/> was advanced;
    /// <see langword="false"/> when more bytes are needed (<paramref name="buffer"/> is left unchanged).
    /// </returns>
    /// <exception cref="MqttProtocolException">
    /// Thrown when the bytes violate MQTT v3.1.1 wire rules or exceed <paramref name="maxPacketSize"/>
    /// (<paramref name="buffer"/> is left unchanged).
    /// </exception>
    public static bool TryDecode(
        ref ReadOnlySequence<byte> buffer,
        [NotNullWhen(true)] out MqttPacket? packet,
        int? maxPacketSize = null)
    {
        if (TryDecode(buffer, out packet, out SequencePosition consumed, out _, maxPacketSize))
        {
            buffer = buffer.Slice(consumed);
            return true;
        }

        return false;
    }

    /// <summary>
    /// Attempts to decode a single MQTT packet from the buffer sequence without modifying the buffer reference directly.
    /// Returns consumed and examined positions for compatibility with <c>System.IO.Pipelines</c>.
    /// </summary>
    /// <returns>
    /// <see langword="true"/> when a complete packet was decoded;
    /// <see langword="false"/> when more bytes are needed.
    /// </returns>
    /// <exception cref="MqttProtocolException">
    /// Thrown when the bytes violate MQTT v3.1.1 wire rules or exceed <paramref name="maxPacketSize"/>.
    /// </exception>
    public static bool TryDecode(
        ReadOnlySequence<byte> buffer,
        [NotNullWhen(true)] out MqttPacket? packet,
        out SequencePosition consumed,
        out SequencePosition examined,
        int? maxPacketSize = null)
    {
        packet = null;
        consumed = buffer.Start;
        examined = buffer.End;

        if (buffer.Length < 2)
        {
            return false;
        }

        var reader = new SequenceReader<byte>(buffer);

        if (!reader.TryRead(out byte headerByte))
        {
            return false;
        }

        var packetType = (PacketType)(headerByte >> 4);
        byte flags = (byte)(headerByte & 0x0F);

        if (!MqttRemainingLength.TryRead(ref reader, out int remainingLength, out int lengthBytes))
        {
            return false;
        }

        int headerLength = 1 + lengthBytes;
        long totalLength = headerLength + remainingLength;

        if (maxPacketSize.HasValue && totalLength > maxPacketSize.Value)
        {
            throw new MqttProtocolException(
                $"Packet total length {totalLength} bytes exceeds maximum allowed {maxPacketSize.Value} bytes.");
        }

        ValidateFixedHeaderFlags(packetType, flags);

        if (buffer.Length < totalLength)
        {
            return false;
        }

        // We have the complete packet
        ReadOnlySequence<byte> packetBody = buffer.Slice(headerLength, remainingLength);
        SequencePosition packetEnd = buffer.GetPosition(totalLength);
        consumed = packetEnd;
        examined = packetEnd;

        var bodyReader = new SequenceReader<byte>(packetBody);
        packet = DecodePacket(packetType, flags, ref bodyReader, packetBody);

        if (bodyReader.Remaining > 0)
        {
            throw new MqttProtocolException(
                $"Trailing {bodyReader.Remaining} unexpected byte(s) in {packetType} packet.");
        }

        return true;
    }

    private static void ValidateFixedHeaderFlags(PacketType type, byte flags)
    {
        switch (type)
        {
            case PacketType.Connect:
            case PacketType.ConnAck:
            case PacketType.PubAck:
            case PacketType.SubAck:
            case PacketType.UnsubAck:
            case PacketType.PingReq:
            case PacketType.PingResp:
            case PacketType.Disconnect:
                if (flags != 0)
                {
                    throw new MqttProtocolException($"[MQTT-2.2.2-2] Flags for packet type {type} MUST be 0, found: {flags}.");
                }
                break;

            case PacketType.Subscribe:
                if (flags != 0x02)
                {
                    throw new MqttProtocolException($"[MQTT-3.8.1-1] Reserved flags for SUBSCRIBE MUST be 0010 (0x02), found: {flags}.");
                }
                break;

            case PacketType.Unsubscribe:
                if (flags != 0x02)
                {
                    throw new MqttProtocolException($"[MQTT-3.10.1-1] Reserved flags for UNSUBSCRIBE MUST be 0010 (0x02), found: {flags}.");
                }
                break;

            case PacketType.Publish:
                var publishFlags = (PublishFlags)flags;
                byte qosBits = (byte)(((byte)(publishFlags & PublishFlags.QoSMask)) >> 1);
                if (qosBits == 3)
                {
                    throw new MqttProtocolException("[MQTT-3.3.1-4] PUBLISH QoS 3 is reserved and MUST NOT be used.");
                }
                if (qosBits == 0 && publishFlags.HasFlag(PublishFlags.Duplicate))
                {
                    throw new MqttProtocolException("[MQTT-3.3.1-2] The DUP flag MUST be set to 0 for all QoS 0 messages.");
                }
                break;

            default:
                throw new MqttProtocolException($"Invalid or unsupported packet type: {type}.");
        }
    }

    private static MqttPacket DecodePacket(
        PacketType packetType,
        byte flags,
        ref SequenceReader<byte> reader,
        ReadOnlySequence<byte> bodySequence)
    {
        return packetType switch
        {
            PacketType.Connect => DecodeConnect(ref reader),
            PacketType.ConnAck => DecodeConnAck(ref reader),
            PacketType.Publish => DecodePublish(flags, ref reader, bodySequence),
            PacketType.PubAck => DecodePubAck(ref reader),
            PacketType.Subscribe => DecodeSubscribe(ref reader),
            PacketType.SubAck => DecodeSubAck(ref reader),
            PacketType.Unsubscribe => DecodeUnsubscribe(ref reader),
            PacketType.UnsubAck => DecodeUnsubAck(ref reader),
            PacketType.PingReq => PingReqPacket.Instance,
            PacketType.PingResp => PingRespPacket.Instance,
            PacketType.Disconnect => DisconnectPacket.Instance,
            _ => throw new MqttProtocolException($"Unsupported packet type: {packetType}")
        };
    }

    private static ConnectPacket DecodeConnect(ref SequenceReader<byte> reader)
    {
        string protocolName = ReadString(ref reader, "Protocol Name in CONNECT");
        if (protocolName != MqttProtocolConstants.ProtocolName)
        {
            throw new MqttProtocolException($"[MQTT-3.1.2-1] Invalid protocol name '{protocolName}', expected '{MqttProtocolConstants.ProtocolName}'.");
        }

        byte protocolLevel = ReadByte(ref reader, "Protocol Level in CONNECT");
        if (protocolLevel != MqttProtocolConstants.ProtocolLevel)
        {
            // [MQTT-3.1.2-2] Stop parsing body (other protocol versions have different layouts)
            // and let the connection handler respond with CONNACK 0x01 and close.
            reader.Advance(reader.Remaining);
            return new ConnectPacket
            {
                ProtocolName = protocolName,
                ProtocolLevel = protocolLevel
            };
        }

        byte connectFlagsByte = ReadByte(ref reader, "Connect Flags");
        var connectFlags = (ConnectFlags)connectFlagsByte;

        // [MQTT-3.1.2-3] The Server MUST validate that the reserved flag in the CONNECT packet is set to 0.
        if (connectFlags.HasFlag(ConnectFlags.Reserved))
        {
            throw new MqttProtocolException("[MQTT-3.1.2-3] The reserved flag in CONNECT packet MUST be 0.");
        }

        bool cleanSession = connectFlags.HasFlag(ConnectFlags.CleanSession);
        bool willFlag = connectFlags.HasFlag(ConnectFlags.WillFlag);
        var willQoS = (MqttQoS)(((byte)(connectFlags & ConnectFlags.WillQoSMask)) >> 3);
        bool willRetain = connectFlags.HasFlag(ConnectFlags.WillRetain);
        bool passwordFlag = connectFlags.HasFlag(ConnectFlags.PasswordFlag);
        bool usernameFlag = connectFlags.HasFlag(ConnectFlags.UserNameFlag);

        if (!willFlag && (willQoS != MqttQoS.AtMostOnce || willRetain))
        {
            throw new MqttProtocolException("[MQTT-3.1.2-11] If Will Flag is 0, Will QoS and Will Retain MUST be 0.");
        }

        if (willQoS == (MqttQoS)3)
        {
            throw new MqttProtocolException("[MQTT-3.1.2-14] Will QoS MUST NOT be 3.");
        }

        if (!usernameFlag && passwordFlag)
        {
            throw new MqttProtocolException("[MQTT-3.1.2-22] If the User Name Flag is 0, Password Flag MUST be 0.");
        }

        ushort keepAlive = ReadUInt16(ref reader, "KeepAlive");
        string clientId = ReadString(ref reader, "Client Identifier");

        MqttWill? will = null;
        if (willFlag)
        {
            string rawWillTopic = ReadString(ref reader, "Will Topic");
            if (!TopicName.TryCreate(rawWillTopic, out TopicName? willTopic))
            {
                throw new MqttProtocolException($"[MQTT-4.7.1-1] [MQTT-4.7.3-1] Invalid Will Topic Name: '{rawWillTopic}'.");
            }

            ReadOnlyMemory<byte> willMessage = ReadBinary(ref reader, "Will Message");
            will = new MqttWill(willTopic, willMessage, willQoS, willRetain);
        }

        MqttCredentials? credentials = null;
        if (usernameFlag)
        {
            string username = ReadString(ref reader, "Username");
            ReadOnlyMemory<byte>? password = passwordFlag
                ? ReadBinary(ref reader, "Password")
                : (ReadOnlyMemory<byte>?)null;

            credentials = new MqttCredentials(username, password);
        }

        return new ConnectPacket
        {
            ProtocolName = protocolName,
            ProtocolLevel = protocolLevel,
            CleanSession = cleanSession,
            KeepAliveSeconds = keepAlive,
            ClientId = clientId,
            Will = will,
            Credentials = credentials
        };
    }

    private static ConnAckPacket DecodeConnAck(ref SequenceReader<byte> reader)
    {
        byte flagsByte = ReadByte(ref reader, "CONNACK flags");

        if ((flagsByte & 0xFE) != 0)
        {
            throw new MqttProtocolException("[MQTT-3.2.2-2] The 7 reserved bits in CONNACK flags MUST be 0.");
        }

        bool sessionPresent = (flagsByte & 0x01) != 0;
        byte returnCodeByte = ReadByte(ref reader, "CONNACK return code");

        if (returnCodeByte > (byte)ConnectReturnCode.NotAuthorized)
        {
            throw new MqttProtocolException($"[MQTT-3.2.2-3] Invalid CONNACK return code: 0x{returnCodeByte:X2}.");
        }

        var returnCode = (ConnectReturnCode)returnCodeByte;
        if (returnCode != ConnectReturnCode.Accepted && sessionPresent)
        {
            throw new MqttProtocolException("[MQTT-3.2.2-4] If a server sends a CONNACK packet containing a non-zero return code it MUST set Session Present to 0.");
        }

        return new ConnAckPacket
        {
            SessionPresent = sessionPresent,
            ReturnCode = returnCode
        };
    }

    private static PublishPacket DecodePublish(byte flags, ref SequenceReader<byte> reader, ReadOnlySequence<byte> bodySequence)
    {
        var publishFlags = (PublishFlags)flags;
        bool dup = publishFlags.HasFlag(PublishFlags.Duplicate);
        var qos = (MqttQoS)(((byte)(publishFlags & PublishFlags.QoSMask)) >> 1);
        bool retain = publishFlags.HasFlag(PublishFlags.Retain);

        if (qos == MqttQoS.ExactlyOnce)
        {
            throw new MqttProtocolException("QoS 2 PUBLISH is not supported.");
        }

        string rawTopic = ReadString(ref reader, "Topic Name in PUBLISH");
        if (!TopicName.TryCreate(rawTopic, out TopicName? topic))
        {
            throw new MqttProtocolException($"[MQTT-4.7.1-1] [MQTT-4.7.3-1] Invalid Topic Name in PUBLISH: '{rawTopic}'.");
        }

        PacketId? packetId = qos > MqttQoS.AtMostOnce
            ? ReadPacketId(ref reader, "PUBLISH")
            : null;

        // Remaining bytes form the Payload
        ReadOnlySequence<byte> payloadSequence = bodySequence.Slice(reader.Position);
        ReadOnlyMemory<byte> payload = payloadSequence.Length > 0 ? payloadSequence.ToArray() : ReadOnlyMemory<byte>.Empty;
        reader.Advance(payloadSequence.Length);

        return qos == MqttQoS.AtMostOnce
            ? PublishPacket.CreateQoS0(topic, payload, retain)
            : PublishPacket.CreateQoS1(topic, packetId!.Value, payload, dup, retain);
    }

    private static PubAckPacket DecodePubAck(ref SequenceReader<byte> reader)
    {
        PacketId packetId = ReadPacketId(ref reader, "PUBACK");
        return new PubAckPacket { PacketId = packetId };
    }

    private static SubscribePacket DecodeSubscribe(ref SequenceReader<byte> reader)
    {
        PacketId packetId = ReadPacketId(ref reader, "SUBSCRIBE");

        var subscriptions = new List<TopicSubscription>();

        while (reader.Remaining > 0)
        {
            string rawFilter = ReadString(ref reader, "topic filter in SUBSCRIBE");
            if (!TopicFilter.TryCreate(rawFilter, out TopicFilter? topicFilter))
            {
                throw new MqttProtocolException("[MQTT-4.7.1-2] [MQTT-4.7.3-1] Invalid or empty topic filter in SUBSCRIBE.");
            }

            byte qosByte = ReadByte(ref reader, "requested QoS in SUBSCRIBE");

            if ((qosByte & 0xFC) != 0)
            {
                throw new MqttProtocolException("[MQTT-3.8.3-4] Reserved bits in SUBSCRIBE requested QoS MUST be 0.");
            }

            var qos = (MqttQoS)qosByte;
            if (qos > MqttQoS.ExactlyOnce)
            {
                throw new MqttProtocolException($"Invalid QoS {qosByte} in SUBSCRIBE.");
            }

            subscriptions.Add(new TopicSubscription(topicFilter, qos));
        }

        if (subscriptions.Count == 0)
        {
            throw new MqttProtocolException("[MQTT-3.8.3-3] SUBSCRIBE must contain at least one topic filter.");
        }

        return new SubscribePacket
        {
            PacketId = packetId,
            Subscriptions = subscriptions
        };
    }

    private static SubAckPacket DecodeSubAck(ref SequenceReader<byte> reader)
    {
        PacketId packetId = ReadPacketId(ref reader, "SUBACK");

        var returnCodes = new List<SubscribeReturnCode>();

        while (reader.Remaining > 0)
        {
            byte codeByte = ReadByte(ref reader, "SUBACK return code");

            if (!Enum.IsDefined((SubscribeReturnCode)codeByte))
            {
                throw new MqttProtocolException($"[MQTT-3.9.3-2] Invalid SUBACK return code: 0x{codeByte:X2}.");
            }

            returnCodes.Add((SubscribeReturnCode)codeByte);
        }

        if (returnCodes.Count == 0)
        {
            throw new MqttProtocolException("SUBACK must contain at least one return code.");
        }

        return new SubAckPacket
        {
            PacketId = packetId,
            ReturnCodes = returnCodes
        };
    }

    private static UnsubscribePacket DecodeUnsubscribe(ref SequenceReader<byte> reader)
    {
        PacketId packetId = ReadPacketId(ref reader, "UNSUBSCRIBE");

        var topics = new List<TopicFilter>();

        while (reader.Remaining > 0)
        {
            string rawTopic = ReadString(ref reader, "topic filter in UNSUBSCRIBE");
            if (!TopicFilter.TryCreate(rawTopic, out TopicFilter? topicFilter))
            {
                throw new MqttProtocolException("[MQTT-4.7.1-2] [MQTT-4.7.3-1] Invalid or empty topic filter in UNSUBSCRIBE.");
            }

            topics.Add(topicFilter);
        }

        if (topics.Count == 0)
        {
            throw new MqttProtocolException("[MQTT-3.10.3-2] UNSUBSCRIBE must contain at least one topic filter.");
        }

        return new UnsubscribePacket
        {
            PacketId = packetId,
            Filters = topics
        };
    }

    private static UnsubAckPacket DecodeUnsubAck(ref SequenceReader<byte> reader)
    {
        PacketId packetId = ReadPacketId(ref reader, "UNSUBACK");
        return new UnsubAckPacket { PacketId = packetId };
    }

    private static PacketId ReadPacketId(ref SequenceReader<byte> reader, string packetName)
    {
        ushort rawId = ReadUInt16(ref reader, $"Packet Identifier in {packetName}");
        if (!PacketId.TryCreate(rawId, out PacketId packetId))
        {
            throw new MqttProtocolException($"[MQTT-2.3.1-1] Packet Identifier in {packetName} MUST be non-zero.");
        }

        return packetId;
    }

    private static byte ReadByte(ref SequenceReader<byte> reader, string fieldName)
    {
        if (!reader.TryRead(out byte value))
        {
            throw new MqttProtocolException($"Unexpected EOF reading {fieldName}.");
        }

        return value;
    }

    private static ushort ReadUInt16(ref SequenceReader<byte> reader, string fieldName)
    {
        if (!MqttPrimitives.TryReadUInt16(ref reader, out ushort value))
        {
            throw new MqttProtocolException($"Unexpected EOF reading {fieldName}.");
        }

        return value;
    }

    private static string ReadString(ref SequenceReader<byte> reader, string fieldName)
    {
        if (!MqttPrimitives.TryReadString(ref reader, out string? value))
        {
            throw new MqttProtocolException($"Unexpected EOF reading {fieldName}.");
        }

        return value;
    }

    private static ReadOnlyMemory<byte> ReadBinary(ref SequenceReader<byte> reader, string fieldName)
    {
        ushort length = ReadUInt16(ref reader, $"{fieldName} length");
        if (reader.Remaining < length)
        {
            throw new MqttProtocolException($"Unexpected EOF reading {fieldName} payload.");
        }

        ReadOnlySequence<byte> slice = reader.Sequence.Slice(reader.Position, length);
        reader.Advance(length);
        return slice.Length > 0 ? slice.ToArray() : ReadOnlyMemory<byte>.Empty;
    }
}
