using System.Buffers;
using FsCheck;
using FsCheck.Fluent;
using FsCheck.Xunit;
using MQTTnet.Formatter;
using MQTTnet.Formatter.V3;
using MQTTnet.Packets;
using MQTTnet.Protocol;
using NottMQ.Protocol.Codecs;
using NottMQ.Protocol.Exceptions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;
using MqttPacket = NottMQ.Protocol.Packets.MqttPacket;

namespace NottMQ.Tests.Unit.Pbt;

public class OraclePropertyTests
{
    // PP1: NottMQ encodes the exact same bytes as MQTTnet's independent V3.1.1 formatter for PUBLISH.
    [Property(Arbitrary = new[] { typeof(MqttPacketGenerators) }, MaxTest = 200)]
    public Property PublishPacket_BytesMatchMqttNetFormatter_AndRoundtrip(PublishPacket packet)
    {
        var nottBuffer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(packet, nottBuffer);

        var mqttNetPacket = new MqttPublishPacket
        {
            Topic = packet.Topic.Value,
            QualityOfServiceLevel = (MqttQualityOfServiceLevel)packet.QualityOfService,
            PacketIdentifier = packet.PacketId?.Value ?? 0,
            Dup = packet.Duplicate,
            Retain = packet.Retain,
            PayloadSegment = packet.Payload.ToArray()
        };

        byte[] mqttNetBytes = EncodeWithMqttNet(mqttNetPacket);

        bool bytesEqual = nottBuffer.WrittenSpan.SequenceEqual(mqttNetBytes);

        var seq = new ReadOnlySequence<byte>(mqttNetBytes);
        bool decodedOk = MqttDecoder.TryDecode(ref seq, out MqttPacket? decoded);
        bool decodedMatches = decodedOk &&
                              decoded is PublishPacket p &&
                              p.Equals(packet) &&
                              seq.Length == 0;

        return (bytesEqual && decodedMatches).ToProperty();
    }

    // PP1: NottMQ encodes the exact same bytes as MQTTnet's independent V3.1.1 formatter for CONNACK.
    [Property(Arbitrary = new[] { typeof(MqttPacketGenerators) }, MaxTest = 100)]
    public Property ConnAckPacket_BytesMatchMqttNetFormatter(ConnAckPacket packet)
    {
        var nottBuffer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(packet, nottBuffer);

        var mqttNetPacket = new MqttConnAckPacket
        {
            IsSessionPresent = packet.SessionPresent,
            ReturnCode = (MqttConnectReturnCode)packet.ReturnCode
        };

        byte[] mqttNetBytes = EncodeWithMqttNet(mqttNetPacket);

        return nottBuffer.WrittenSpan.SequenceEqual(mqttNetBytes).ToProperty();
    }

    // PP1: MQTTnet-encoded CONNECT (with Will and Credentials) decodes in NottMQ to the exact same fields.
    [Property(Arbitrary = new[] { typeof(MqttPacketGenerators) }, MaxTest = 100)]
    public Property ConnectPacket_FromMqttNetFormatter_DecodesIdentically(ConnectPacket packet)
    {
        var mqttNetPacket = new MqttConnectPacket
        {
            ClientId = packet.ClientId,
            CleanSession = packet.CleanSession,
            KeepAlivePeriod = packet.KeepAliveSeconds,
            Username = packet.Credentials?.Username,
            Password = packet.Credentials?.Password?.ToArray(),
            WillFlag = packet.Will is not null,
            WillTopic = packet.Will?.Topic.Value,
            WillMessage = packet.Will?.Message.ToArray(),
            WillQoS = packet.Will is not null
                ? (MqttQualityOfServiceLevel)packet.Will.QoS
                : MqttQualityOfServiceLevel.AtMostOnce,
            WillRetain = packet.Will?.Retain ?? false
        };

        byte[] mqttNetBytes = EncodeWithMqttNet(mqttNetPacket);

        var seq = new ReadOnlySequence<byte>(mqttNetBytes);
        bool ok = MqttDecoder.TryDecode(ref seq, out MqttPacket? decoded);

        return (ok && decoded is ConnectPacket c && c.Equals(packet) && seq.Length == 0).ToProperty();
    }

    // PP2: Damaged valid packets never fail with an undocumented exception.
    [Property(Arbitrary = new[] { typeof(MqttPacketGenerators) }, MaxTest = 300)]
    public Property Decoder_DamagedValidPacket_NeverThrowsUnexpectedException(
        MqttPacket packet,
        byte mutationKind,
        NonNegativeInt positionSeed,
        byte xorByte)
    {
        var writer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(packet, writer);
        byte[] original = writer.WrittenSpan.ToArray();

        int pos = positionSeed.Get % original.Length;
        byte[] damaged = (mutationKind % 3) switch
        {
            0 => MutateFlip(original, pos, xorByte == 0 ? (byte)0xFF : xorByte),
            1 => MutateRemove(original, pos),
            _ => MutateInsert(original, pos, xorByte)
        };

        var seq = new ReadOnlySequence<byte>(damaged);
        try
        {
            bool decoded = MqttDecoder.TryDecode(seq, out MqttPacket? _, out SequencePosition consumed, out _);
            if (!decoded)
            {
                return consumed.Equals(seq.Start).ToProperty();
            }

            return true.ToProperty();
        }
        catch (MqttProtocolException)
        {
            return true.ToProperty();
        }
        catch
        {
            return false.ToProperty();
        }
    }

    private static byte[] EncodeWithMqttNet(MQTTnet.Packets.MqttPacket packet)
    {
        var formatter = new MqttV3PacketFormatter(new MqttBufferWriter(4096, 65535), MqttProtocolVersion.V311);
        return formatter.Encode(packet).ToArray();
    }

    private static byte[] MutateFlip(byte[] source, int pos, byte mask)
    {
        byte[] copy = (byte[])source.Clone();
        copy[pos] ^= mask;
        return copy;
    }

    private static byte[] MutateRemove(byte[] source, int pos)
    {
        if (source.Length <= 1) return [];
        byte[] result = new byte[source.Length - 1];
        Array.Copy(source, 0, result, 0, pos);
        Array.Copy(source, pos + 1, result, pos, source.Length - pos - 1);
        return result;
    }

    private static byte[] MutateInsert(byte[] source, int pos, byte value)
    {
        byte[] result = new byte[source.Length + 1];
        Array.Copy(source, 0, result, 0, pos);
        result[pos] = value;
        Array.Copy(source, pos, result, pos + 1, source.Length - pos);
        return result;
    }
}
