using System.Buffers;
using FluentAssertions;
using NottMQ.Protocol.Codecs;
using NottMQ.Protocol.Exceptions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;
using Xunit;

namespace NottMQ.Tests.Unit.Protocol;

public class SpecConformanceTests
{
    [Theory]
    [InlineData(PacketType.Connect, 0x01)]
    [InlineData(PacketType.ConnAck, 0x02)]
    [InlineData(PacketType.PubAck, 0x04)]
    [InlineData(PacketType.SubAck, 0x08)]
    [InlineData(PacketType.UnsubAck, 0x01)]
    [InlineData(PacketType.PingReq, 0x02)]
    [InlineData(PacketType.PingResp, 0x04)]
    [InlineData(PacketType.Disconnect, 0x08)]
    public void NonZero_ReservedFlags_ThrowsProtocolException(PacketType type, byte invalidFlag)
    {
        byte firstByte = (byte)(((byte)type << 4) | (invalidFlag & 0x0F));
        byte[] bytes = [firstByte, 0x00];
        var sequence = new ReadOnlySequence<byte>(bytes);

        var act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>()
            .WithMessage("*[MQTT-2.2.2-2]*");
    }

    [Theory]
    [InlineData(0x00)]
    [InlineData(0x01)]
    [InlineData(0x03)]
    public void Subscribe_InvalidReservedFlags_ThrowsProtocolException(byte invalidFlags)
    {
        byte firstByte = (byte)(((byte)PacketType.Subscribe << 4) | (invalidFlags & 0x0F));
        byte[] bytes = [firstByte, 0x05, 0x00, 0x01, 0x00, 0x01, (byte)'a', 0x00];
        var sequence = new ReadOnlySequence<byte>(bytes);

        var act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>()
            .WithMessage("*[MQTT-3.8.1-1]*");
    }

    [Theory]
    [InlineData(0x00)]
    [InlineData(0x01)]
    [InlineData(0x03)]
    public void Unsubscribe_InvalidReservedFlags_ThrowsProtocolException(byte invalidFlags)
    {
        byte firstByte = (byte)(((byte)PacketType.Unsubscribe << 4) | (invalidFlags & 0x0F));
        byte[] bytes = [firstByte, 0x05, 0x00, 0x01, 0x00, 0x01, (byte)'a'];
        var sequence = new ReadOnlySequence<byte>(bytes);

        var act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>()
            .WithMessage("*[MQTT-3.10.1-1]*");
    }

    [Fact]
    public void Publish_QoS3_ThrowsProtocolException()
    {
        // bits 2-1 = 11 (QoS 3)
        byte firstByte = (byte)(((byte)PacketType.Publish << 4) | 0x06);
        byte[] bytes = [firstByte, 0x04, 0x00, 0x01, (byte)'a', 0x00];
        var sequence = new ReadOnlySequence<byte>(bytes);

        var act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>()
            .WithMessage("*[MQTT-3.3.1-4]*");
    }

    [Fact]
    public void Publish_QoS0_With_DuplicateFlagSet_ThrowsProtocolException()
    {
        // QoS 0, DUP = 1 (bit 3) -> flags = 0x08
        byte firstByte = (byte)(((byte)PacketType.Publish << 4) | 0x08);
        byte[] bytes = [firstByte, 0x03, 0x00, 0x01, (byte)'a'];
        var sequence = new ReadOnlySequence<byte>(bytes);

        var act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>()
            .WithMessage("*[MQTT-3.3.1-2]*");
    }

    [Theory]
    [InlineData("sensor/+")]
    [InlineData("sensor/#")]
    [InlineData("a/+/c")]
    public void Publish_WithWildcardsInTopic_ThrowsProtocolException(string invalidTopic)
    {
        var customWriter = new ArrayBufferWriter<byte>();
        customWriter.Write(new byte[] { 0x30 });

        var bodyWriter = new ArrayBufferWriter<byte>();
        MqttPrimitives.WriteString(bodyWriter, invalidTopic);
        MqttRemainingLength.Write(customWriter, bodyWriter.WrittenCount);
        customWriter.Write(bodyWriter.WrittenSpan);

        var sequence = new ReadOnlySequence<byte>(customWriter.WrittenMemory);
        var act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>()
            .WithMessage("*[MQTT-4.7.1-1]*");
    }

    [Fact]
    public void Connect_ReservedBitNotZero_ThrowsProtocolException()
    {
        var writer = new ArrayBufferWriter<byte>();
        writer.Write(new byte[] { 0x10 }); // Connect Fixed Header

        var body = new ArrayBufferWriter<byte>();
        MqttPrimitives.WriteString(body, "MQTT");
        body.Write(new byte[] { 0x04 }); // Protocol level 4
        body.Write(new byte[] { 0x03 }); // CleanSession (0x02) + Reserved bit 0 set (0x01) -> 0x03
        MqttPrimitives.WriteUInt16(body, 60);
        MqttPrimitives.WriteString(body, "client");

        MqttRemainingLength.Write(writer, body.WrittenCount);
        writer.Write(body.WrittenSpan);

        var sequence = new ReadOnlySequence<byte>(writer.WrittenMemory);
        var act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>()
            .WithMessage("*[MQTT-3.1.2-3]*");
    }

    [Fact]
    public void Connect_PasswordWithoutUsername_ThrowsProtocolException()
    {
        var writer = new ArrayBufferWriter<byte>();
        writer.Write(new byte[] { 0x10 }); // Connect Fixed Header

        var body = new ArrayBufferWriter<byte>();
        MqttPrimitives.WriteString(body, "MQTT");
        body.Write(new byte[] { 0x04 }); // Protocol level 4
        body.Write(new byte[] { 0x42 }); // CleanSession (0x02) + Password (0x40), Username not set
        MqttPrimitives.WriteUInt16(body, 60);
        MqttPrimitives.WriteString(body, "client");
        MqttPrimitives.WriteString(body, "password");

        MqttRemainingLength.Write(writer, body.WrittenCount);
        writer.Write(body.WrittenSpan);

        var sequence = new ReadOnlySequence<byte>(writer.WrittenMemory);
        var act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>()
            .WithMessage("*[MQTT-3.1.2-22]*");
    }

    [Fact]
    public void ConnAck_ReservedBitsSet_ThrowsProtocolException()
    {
        // Byte 1 has bit 2 set (0x04) which is reserved
        byte[] bytes = [0x20, 0x02, 0x04, 0x00];
        var sequence = new ReadOnlySequence<byte>(bytes);

        var act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>()
            .WithMessage("*[MQTT-3.2.2-2]*");
    }

    public static TheoryData<string, byte[]> InvalidWirePackets => new()
    {
        // Reserved packet types 0 and 15
        { "Reserved type 0", [0x00, 0x00] },
        { "Reserved type 15", [0xF0, 0x00] },
        // Overlong Remaining Length
        { "Overlong Remaining Length", [0xC0, 0x80, 0x00] },
        // Trailing bytes after fixed-length packet body
        { "PINGREQ with trailing bytes", [0xC0, 0x02, 0x00, 0x00] },
        { "DISCONNECT with trailing bytes", [0xE0, 0x01, 0x00] },
        { "PUBACK with trailing bytes", [0x40, 0x03, 0x00, 0x01, 0xFF] },
        { "CONNACK with trailing bytes", [0x20, 0x03, 0x00, 0x00, 0xFF] },
        { "CONNECT with trailing bytes", [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x01, (byte)'a', 0x99] },
        // PacketId == 0 ([MQTT-2.3.1-1])
        { "PUBLISH QoS 1 with PacketId 0", [0x32, 0x05, 0x00, 0x01, (byte)'a', 0x00, 0x00] },
        { "SUBSCRIBE with PacketId 0", [0x82, 0x06, 0x00, 0x00, 0x00, 0x01, (byte)'a', 0x00] },
        { "UNSUBSCRIBE with PacketId 0", [0xA2, 0x05, 0x00, 0x00, 0x00, 0x01, (byte)'a'] },
        // Empty Topic Name ([MQTT-4.7.3-1])
        { "PUBLISH with empty Topic Name", [0x30, 0x03, 0x00, 0x00, 0x78] },
        // Invalid filters in SUBSCRIBE / UNSUBSCRIBE
        { "SUBSCRIBE with invalid filter a/#/b", [0x82, 0x0A, 0x00, 0x01, 0x00, 0x05, (byte)'a', (byte)'/', (byte)'#', (byte)'/', (byte)'b', 0x00] },
        { "UNSUBSCRIBE with invalid filter a/#/b", [0xA2, 0x09, 0x00, 0x01, 0x00, 0x05, (byte)'a', (byte)'/', (byte)'#', (byte)'/', (byte)'b'] },
        // SUBSCRIBE reserved QoS bits & QoS 3
        { "SUBSCRIBE reserved QoS bits", [0x82, 0x06, 0x00, 0x01, 0x00, 0x01, (byte)'a', 0x04] },
        { "SUBSCRIBE QoS 3", [0x82, 0x06, 0x00, 0x01, 0x00, 0x01, (byte)'a', 0x03] },
        // Empty SUBSCRIBE / UNSUBSCRIBE / SUBACK
        { "SUBSCRIBE empty payload", [0x82, 0x02, 0x00, 0x01] },
        { "UNSUBSCRIBE empty payload", [0xA2, 0x02, 0x00, 0x01] },
        { "SUBACK empty payload", [0x90, 0x02, 0x00, 0x01] },
        // CONNACK reserved return code & [MQTT-3.2.2-4]
        { "CONNACK reserved return code 6", [0x20, 0x02, 0x00, 0x06] },
        { "CONNACK SessionPresent=1 with non-zero code", [0x20, 0x02, 0x01, 0x02] },
        // SUBACK invalid return code
        { "SUBACK invalid return code 0x03", [0x90, 0x03, 0x00, 0x01, 0x03] },
        // CONNECT rules: protocol name, WillQoS/WillRetain without WillFlag, WillQoS=3
        { "CONNECT wrong protocol name", [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'I', (byte)'s', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'1'] },
        { "CONNECT WillQoS=1 when WillFlag=0", [0x10, 0x0A, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x0A, 0x00, 0x3C] },
        { "CONNECT WillQoS=3", [0x10, 0x0A, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x1C, 0x00, 0x3C] },
        // Ill-formed UTF-8 & U+0000 in ClientId
        { "CONNECT ill-formed UTF-8 ClientId", [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, 0xFF, 0xFE] },
        { "CONNECT U+0000 in ClientId", [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'a', 0x00] },
        // Truncated (EOF) bodies
        { "PUBACK truncated", [0x40, 0x01, 0x00] },
        { "UNSUBACK truncated", [0xB0, 0x01, 0x00] },
        { "CONNACK truncated", [0x20, 0x01, 0x00] },
        { "PUBLISH truncated topic", [0x30, 0x02, 0x00, 0x05] },
        { "PUBLISH QoS 1 truncated PacketId", [0x32, 0x04, 0x00, 0x01, (byte)'a', 0x00] },
        { "SUBSCRIBE truncated filter string", [0x82, 0x05, 0x00, 0x01, 0x00, 0x05, (byte)'a'] },
        { "UNSUBSCRIBE truncated filter string", [0xA2, 0x05, 0x00, 0x01, 0x00, 0x05, (byte)'a'] },
        { "CONNECT truncated header", [0x10, 0x02, 0x00, 0x04] },
        // PUBACK with PacketId = 0
        { "PUBACK PacketId 0", [0x40, 0x02, 0x00, 0x00] },
        // Invalid/empty Will topic in CONNECT
        { "CONNECT empty Will topic", [0x10, 0x12, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x06, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'1', 0x00, 0x00, 0x00, 0x00] },
        { "CONNECT wildcard Will topic", [0x10, 0x15, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x06, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'1', 0x00, 0x03, (byte)'a', (byte)'/', (byte)'+', 0x00, 0x00] },
        // Unsupported QoS 2 packet types (PUBREC=5, PUBREL=6, PUBCOMP=7)
        { "PUBREC rejected", [0x50, 0x02, 0x00, 0x01] },
        { "PUBREL rejected", [0x62, 0x02, 0x00, 0x01] },
        { "PUBCOMP rejected", [0x70, 0x02, 0x00, 0x01] },
        // Invalid UTF-8 in PUBLISH / SUBSCRIBE / UNSUBSCRIBE / Will / Username
        { "PUBLISH ill-formed UTF-8 topic", [0x30, 0x04, 0x00, 0x02, 0xFF, 0xFE] },
        { "SUBSCRIBE ill-formed UTF-8 filter", [0x82, 0x07, 0x00, 0x01, 0x00, 0x02, 0xFF, 0xFE, 0x00] },
        { "UNSUBSCRIBE ill-formed UTF-8 filter", [0xA2, 0x06, 0x00, 0x01, 0x00, 0x02, 0xFF, 0xFE] },
        { "CONNECT ill-formed UTF-8 Will topic", [0x10, 0x14, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x06, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'1', 0x00, 0x02, 0xFF, 0xFE, 0x00, 0x00] },
        { "CONNECT ill-formed UTF-8 Username", [0x10, 0x12, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x82, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'1', 0x00, 0x02, 0xFF, 0xFE] },
        // QoS 2 PUBLISH (documented deviation)
        { "PUBLISH QoS 2 rejected", [0x34, 0x05, 0x00, 0x01, (byte)'a', 0x00, 0x01] }
    };

    [Theory]
    [MemberData(nameof(InvalidWirePackets))]
    public void Decoder_InvalidWirePacket_ThrowsProtocolExceptionWithoutConsuming(string caseName, byte[] bytes)
    {
        var sequence = new ReadOnlySequence<byte>(bytes);

        var act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>($"case '{caseName}' must be rejected");
        sequence.Length.Should().Be(bytes.Length);
    }

    [Fact]
    public void Encoder_OversizedWillOrString_ThrowsProtocolException()
    {
        var will70k = new ConnectPacket
        {
            ClientId = "c1",
            Will = new MqttWill(TopicName.Parse("t"), new byte[70_000])
        };

        var writer = new ArrayBufferWriter<byte>();
        Action encodeWill = () => MqttEncoder.Encode(will70k, writer);
        encodeWill.Should().Throw<MqttProtocolException>();

        var string65536 = new string('a', ushort.MaxValue + 1);
        Action writeTooLong = () => MqttPrimitives.WriteString(writer, string65536);
        writeTooLong.Should().Throw<MqttProtocolException>();

        var loneSurrogate = "a\uD800";
        Action writeSurrogate = () => MqttPrimitives.WriteString(writer, loneSurrogate);
        writeSurrogate.Should().Throw<MqttProtocolException>();
    }

    public static TheoryData<string, MqttPacket> ZeroPacketIdPackets => new()
    {
        { "PUBACK", new PubAckPacket { PacketId = default } },
        { "UNSUBACK", new UnsubAckPacket { PacketId = default } },
        {
            "SUBSCRIBE",
            new SubscribePacket
            {
                PacketId = default,
                Subscriptions = [new TopicSubscription(TopicFilter.Parse("a/b"), MqttQoS.AtMostOnce)]
            }
        },
        {
            "SUBACK",
            new SubAckPacket
            {
                PacketId = default,
                ReturnCodes = [SubscribeReturnCode.SuccessQoS0]
            }
        },
        {
            "UNSUBSCRIBE",
            new UnsubscribePacket
            {
                PacketId = default,
                Filters = [TopicFilter.Parse("a/b")]
            }
        },
        {
            "PUBLISH QoS 1",
            PublishPacket.CreateQoS1(TopicName.Parse("a/b"), default)
        }
    };

    [Theory]
    [MemberData(nameof(ZeroPacketIdPackets))]
    public void Encoder_PacketIdZero_ThrowsProtocolExceptionWithoutWriting(string caseName, MqttPacket packet)
    {
        var writer = new ArrayBufferWriter<byte>();

        Action act = () => MqttEncoder.Encode(packet, writer);

        act.Should().Throw<MqttProtocolException>($"case '{caseName}' has PacketId 0")
            .WithMessage("*[MQTT-2.3.1-1]*");
        writer.WrittenCount.Should().Be(0);
    }

    public static TheoryData<string, MqttPacket> UndefinedEnumPackets => new()
    {
        { "CONNACK ReturnCode 9", new ConnAckPacket { ReturnCode = (ConnectReturnCode)9 } },
        {
            "SUBACK ReturnCode 0x42",
            new SubAckPacket
            {
                PacketId = PacketId.Parse(1),
                ReturnCodes = [(SubscribeReturnCode)0x42]
            }
        },
        {
            "SUBSCRIBE QoS 3",
            new SubscribePacket
            {
                PacketId = PacketId.Parse(1),
                Subscriptions = [new TopicSubscription(TopicFilter.Parse("a/b"), (MqttQoS)3)]
            }
        }
    };

    [Theory]
    [MemberData(nameof(UndefinedEnumPackets))]
    public void Encoder_UndefinedEnumValue_ThrowsProtocolExceptionWithoutWriting(string caseName, MqttPacket packet)
    {
        var writer = new ArrayBufferWriter<byte>();

        Action act = () => MqttEncoder.Encode(packet, writer);

        act.Should().Throw<MqttProtocolException>($"case '{caseName}' uses an undefined enum value");
        writer.WrittenCount.Should().Be(0);
    }

    [Fact]
    public void Decoder_InvalidFixedHeaderFlags_ThrowsBeforeFullBodyArrives()
    {
        byte[] shortHttp = "GET / HTTP/1.1\r\n\r\n"u8.ToArray();
        var sequence = new ReadOnlySequence<byte>(shortHttp);

        Action act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>();
        sequence.Length.Should().Be(shortHttp.Length);
    }

    [Fact]
    public void Decoder_ConnectWrongProtocolName_CompletePacket_ThrowsMqtt3121()
    {
        // Complete CONNECT packet with wrong protocol name "MQIs" so failure must come from protocol-name check, not EOF.
        byte[] bytes =
        [
            0x10, 0x0E,
            0x00, 0x04, (byte)'M', (byte)'Q', (byte)'I', (byte)'s',
            0x04, 0x02, 0x00, 0x3C,
            0x00, 0x02, (byte)'c', (byte)'1'
        ];
        var sequence = new ReadOnlySequence<byte>(bytes);

        Action act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>().WithMessage("*[MQTT-3.1.2-1]*");
    }

    [Theory]
    [InlineData(0x04)]
    [InlineData(0xFC)]
    public void Decoder_SubscribeReservedQoSBits_ThrowsMqtt3834(byte invalidQoSByte)
    {
        byte[] bytes = [0x82, 0x06, 0x00, 0x01, 0x00, 0x01, (byte)'a', invalidQoSByte];
        var sequence = new ReadOnlySequence<byte>(bytes);

        Action act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>().WithMessage("*[MQTT-3.8.3-4]*");
    }

    [Fact]
    public void Decoder_UnsubscribeValidThenInvalidFilter_ThrowsProtocolException()
    {
        // UNSUBSCRIBE with valid filter "a" followed by invalid filter "a/#/b".
        byte[] bytes =
        [
            0xA2, 0x0C,
            0x00, 0x01,
            0x00, 0x01, (byte)'a',
            0x00, 0x05, (byte)'a', (byte)'/', (byte)'#', (byte)'/', (byte)'b'
        ];
        var sequence = new ReadOnlySequence<byte>(bytes);

        Action act = () => MqttDecoder.TryDecode(ref sequence, out _);

        act.Should().Throw<MqttProtocolException>().WithMessage("*[MQTT-4.7.*");
    }

    [Fact]
    public void Decoder_MaxPacketSizeBoundary_AllowsExactLimitAndRejectsOneByteOver()
    {
        var publish = PublishPacket.CreateQoS0(TopicName.Parse("sensors/temp"), "1234567890"u8.ToArray());
        var writer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(publish, writer);
        byte[] wireBytes = writer.WrittenSpan.ToArray();
        int exactSize = wireBytes.Length;

        var exactSeq = new ReadOnlySequence<byte>(wireBytes);
        MqttDecoder.TryDecode(exactSeq, out MqttPacket? decoded, out _, out _, maxPacketSize: exactSize)
            .Should().BeTrue();
        decoded.Should().Be(publish);

        var overSeq = new ReadOnlySequence<byte>(wireBytes);
        Action actOver = () => MqttDecoder.TryDecode(overSeq, out _, out _, out _, maxPacketSize: exactSize - 1);
        actOver.Should().Throw<MqttProtocolException>().WithMessage("*exceeds maximum allowed*");

        var refSeq = new ReadOnlySequence<byte>(wireBytes);
        Action actRefOver = () => MqttDecoder.TryDecode(ref refSeq, out _, maxPacketSize: exactSize - 1);
        actRefOver.Should().Throw<MqttProtocolException>().WithMessage("*exceeds maximum allowed*");
        refSeq.Length.Should().Be(exactSize);
    }

    [Fact]
    public void Encoder_NullTopicElements_ThrowsProtocolExceptionWithoutWriting()
    {
        var writer = new ArrayBufferWriter<byte>();

        Action defaultSub = () => MqttEncoder.Encode(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [default]
        }, writer);
        defaultSub.Should().Throw<MqttProtocolException>();
        writer.WrittenCount.Should().Be(0);

        Action nullWillTopic = () => MqttEncoder.Encode(new ConnectPacket
        {
            ClientId = "c1",
            Will = new MqttWill(null!, "bye"u8.ToArray())
        }, writer);
        nullWillTopic.Should().Throw<MqttProtocolException>();
        writer.WrittenCount.Should().Be(0);

        Action nullUnsubFilter = () => MqttEncoder.Encode(new UnsubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Filters = [null!]
        }, writer);
        nullUnsubFilter.Should().Throw<MqttProtocolException>();
        writer.WrittenCount.Should().Be(0);
    }

    [Theory]
    [InlineData(0x0A)] // WillFlag=0, WillQoS=1, CleanSession=1
    [InlineData(0x22)] // WillFlag=0, WillRetain=1, CleanSession=1
    public void Decoder_ConnectWillFlagZeroWithNonZeroWillQoSOrRetain_ThrowsMqtt31211(byte connectFlags)
    {
        byte[] bytes =
        [
            0x10, 0x0E,
            0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
            0x04, connectFlags, 0x00, 0x3C,
            0x00, 0x02, (byte)'c', (byte)'1'
        ];
        var seq = new ReadOnlySequence<byte>(bytes);

        Action act = () => MqttDecoder.TryDecode(ref seq, out _);

        act.Should().Throw<MqttProtocolException>().WithMessage("*[MQTT-3.1.2-11]*");
    }

    [Fact]
    public void Decoder_ConnectWillQoS3_ThrowsMqtt31214()
    {
        // WillFlag=1 (0x04), WillQoS=3 (0x18), CleanSession=1 (0x02) -> 0x1E
        byte[] bytes =
        [
            0x10, 0x14,
            0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
            0x04, 0x1E, 0x00, 0x3C,
            0x00, 0x02, (byte)'c', (byte)'1',
            0x00, 0x01, (byte)'w',
            0x00, 0x01, (byte)'m'
        ];
        var seq = new ReadOnlySequence<byte>(bytes);

        Action act = () => MqttDecoder.TryDecode(ref seq, out _);

        act.Should().Throw<MqttProtocolException>().WithMessage("*[MQTT-3.1.2-14]*");
    }

    [Fact]
    public void Decoder_ConnectUsernameWithoutPassword_DecodesNullPassword()
    {
        // UserNameFlag=1 (0x80), PasswordFlag=0, CleanSession=1 (0x02) -> 0x82
        byte[] bytes =
        [
            0x10, 0x12,
            0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
            0x04, 0x82, 0x00, 0x3C,
            0x00, 0x02, (byte)'c', (byte)'1',
            0x00, 0x02, (byte)'u', (byte)'1'
        ];
        var seq = new ReadOnlySequence<byte>(bytes);

        MqttDecoder.TryDecode(ref seq, out MqttPacket? packet).Should().BeTrue();
        ConnectPacket connect = packet.Should().BeOfType<ConnectPacket>().Subject;
        connect.Credentials.Should().NotBeNull();
        connect.Credentials!.Username.Should().Be("u1");
        connect.Credentials.Password.Should().BeNull();
    }

    [Fact]
    public void Decoder_ConnectTruncatedFields_ReportsFieldNameInException()
    {
        // Truncated KeepAlive (only 1 byte instead of 2)
        byte[] truncatedKeepAlive =
        [
            0x10, 0x09,
            0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
            0x04, 0x02, 0x00
        ];
        var seq1 = new ReadOnlySequence<byte>(truncatedKeepAlive);
        Action act1 = () => MqttDecoder.TryDecode(ref seq1, out _);
        act1.Should().Throw<MqttProtocolException>().WithMessage("*KeepAlive*");

        // Truncated Client Identifier (declares 4 bytes, only 1 present)
        byte[] truncatedClientId =
        [
            0x10, 0x0D,
            0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
            0x04, 0x02, 0x00, 0x3C,
            0x00, 0x04, (byte)'c'
        ];
        var seq2 = new ReadOnlySequence<byte>(truncatedClientId);
        Action act2 = () => MqttDecoder.TryDecode(ref seq2, out _);
        act2.Should().Throw<MqttProtocolException>().WithMessage("*Client Identifier*");

        // Truncated Will Message payload (declares 5 bytes, only 1 present)
        byte[] truncatedWillPayload =
        [
            0x10, 0x14,
            0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
            0x04, 0x06, 0x00, 0x3C,
            0x00, 0x02, (byte)'c', (byte)'1',
            0x00, 0x01, (byte)'w',
            0x00, 0x05, (byte)'x'
        ];
        var seq3 = new ReadOnlySequence<byte>(truncatedWillPayload);
        Action act3 = () => MqttDecoder.TryDecode(ref seq3, out _);
        act3.Should().Throw<MqttProtocolException>().WithMessage("*Will Message payload*");
    }
}
