using System.Buffers;
using System.Text;
using FluentAssertions;
using NottMQ.Protocol.Codecs;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;
using Xunit;

namespace NottMQ.Tests.Unit.Protocol;

public class PacketEncoderDecoderTests
{
    private static T Roundtrip<T>(T packet) where T : MqttPacket
    {
        var writer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(packet, writer);

        var sequence = new ReadOnlySequence<byte>(writer.WrittenMemory);
        bool success = MqttDecoder.TryDecode(ref sequence, out var decodedPacket);

        success.Should().BeTrue();
        decodedPacket.Should().NotBeNull();
        decodedPacket.Should().BeOfType<T>();
        sequence.Length.Should().Be(0);

        return (T)decodedPacket!;
    }

    [Fact]
    public void ConnectPacket_Roundtrip_Matches()
    {
        var original = new ConnectPacket
        {
            ProtocolName = MqttProtocolConstants.ProtocolName,
            ProtocolLevel = MqttProtocolConstants.ProtocolLevel,
            CleanSession = true,
            KeepAliveSeconds = 30,
            ClientId = "client-12345",
            Credentials = new MqttCredentials("admin", Encoding.UTF8.GetBytes("secret-password")),
            Will = new MqttWill(
                TopicName.Parse("status/will"),
                Encoding.UTF8.GetBytes("offline"),
                MqttQoS.AtLeastOnce,
                Retain: false)
        };

        var decoded = Roundtrip(original);
        decoded.Should().Be(original);
    }

    [Fact]
    public void ConnAckPacket_Roundtrip_Matches()
    {
        var original = new ConnAckPacket
        {
            SessionPresent = true,
            ReturnCode = ConnectReturnCode.Accepted
        };

        var decoded = Roundtrip(original);
        decoded.Should().Be(original);
    }

    [Fact]
    public void PublishPacket_QoS0_Roundtrip_Matches()
    {
        var original = PublishPacket.CreateQoS0(
            TopicName.Parse("sensors/temperature"),
            Encoding.UTF8.GetBytes("24.5C"),
            retain: true);

        var decoded = Roundtrip(original);
        decoded.Should().Be(original);
    }

    [Fact]
    public void PublishPacket_QoS1_Roundtrip_Matches()
    {
        var original = PublishPacket.CreateQoS1(
            TopicName.Parse("sensors/temperature"),
            PacketId.Parse(42),
            Encoding.UTF8.GetBytes("25.0C"),
            duplicate: true,
            retain: false);

        var decoded = Roundtrip(original);
        decoded.Should().Be(original);
    }

    [Fact]
    public void PublishPacket_EmptyPayload_Roundtrip_Matches()
    {
        var original = PublishPacket.CreateQoS0(TopicName.Parse("sensors/ping"));

        var decoded = Roundtrip(original);
        decoded.Should().Be(original);
    }

    [Fact]
    public void PubAckPacket_Roundtrip_Matches()
    {
        var original = new PubAckPacket { PacketId = PacketId.Parse(1234) };

        var decoded = Roundtrip(original);
        decoded.Should().Be(original);
    }

    [Fact]
    public void SubscribePacket_Roundtrip_Matches()
    {
        var original = new SubscribePacket
        {
            PacketId = PacketId.Parse(101),
            Subscriptions = new List<TopicSubscription>
            {
                new(TopicFilter.Parse("home/livingroom/temp"), MqttQoS.AtLeastOnce),
                new(TopicFilter.Parse("home/bedroom/+"), MqttQoS.AtMostOnce)
            }
        };

        var decoded = Roundtrip(original);
        decoded.Should().Be(original);
    }

    [Fact]
    public void SubAckPacket_Roundtrip_Matches()
    {
        var original = new SubAckPacket
        {
            PacketId = PacketId.Parse(101),
            ReturnCodes = new List<SubscribeReturnCode>
            {
                SubscribeReturnCode.SuccessQoS1,
                SubscribeReturnCode.SuccessQoS0,
                SubscribeReturnCode.Failure
            }
        };

        var decoded = Roundtrip(original);
        decoded.Should().Be(original);
    }

    [Fact]
    public void UnsubscribePacket_Roundtrip_Matches()
    {
        var original = new UnsubscribePacket
        {
            PacketId = PacketId.Parse(55),
            Filters = new List<TopicFilter> { TopicFilter.Parse("sensor/temp"), TopicFilter.Parse("sensor/humidity") }
        };

        var decoded = Roundtrip(original);
        decoded.Should().Be(original);
    }

    [Fact]
    public void UnsubAckPacket_Roundtrip_Matches()
    {
        var original = new UnsubAckPacket { PacketId = PacketId.Parse(55) };

        var decoded = Roundtrip(original);
        decoded.Should().Be(original);
    }

    [Fact]
    public void PingReqPacket_Roundtrip_Matches()
    {
        var decoded = Roundtrip(PingReqPacket.Instance);
        decoded.Should().Be(PingReqPacket.Instance);
    }

    [Fact]
    public void PingRespPacket_Roundtrip_Matches()
    {
        var decoded = Roundtrip(PingRespPacket.Instance);
        decoded.Should().Be(PingRespPacket.Instance);
    }

    [Fact]
    public void DisconnectPacket_Roundtrip_Matches()
    {
        var decoded = Roundtrip(DisconnectPacket.Instance);
        decoded.Should().Be(DisconnectPacket.Instance);
    }

    [Fact]
    public void Decode_PublishWithTwoByteRemainingLength_ReadsTopicAndWholePayload()
    {
        byte[] payload = Enumerable.Range(0, 200).Select(i => (byte)i).ToArray();
        // body = topic "t" (2 + 1 bytes) + 200 payload bytes = 203 = 0xCB 0x01
        byte[] bytes = [0x30, 0xCB, 0x01, 0x00, 0x01, (byte)'t', .. payload];
        var sequence = new ReadOnlySequence<byte>(bytes);

        MqttDecoder.TryDecode(ref sequence, out MqttPacket? decoded).Should().BeTrue();

        PublishPacket publish = decoded.Should().BeOfType<PublishPacket>().Which;
        publish.Topic.Value.Should().Be("t");
        publish.QualityOfService.Should().Be(MqttQoS.AtMostOnce);
        publish.Payload.ToArray().Should().Equal(payload);
        sequence.Length.Should().Be(0);
    }

    [Fact]
    public void Encode_KnownAnswerBytes_MatchOasisWireFormat()
    {
        var connAck = new ConnAckPacket { SessionPresent = true, ReturnCode = ConnectReturnCode.Accepted };
        EncodeToBytes(connAck).Should().Equal(0x20, 0x02, 0x01, 0x00);

        var pubAck = new PubAckPacket { PacketId = PacketId.Parse(0x1234) };
        EncodeToBytes(pubAck).Should().Equal(0x40, 0x02, 0x12, 0x34);

        var unsubAck = new UnsubAckPacket { PacketId = PacketId.Parse(0x000A) };
        EncodeToBytes(unsubAck).Should().Equal(0xB0, 0x02, 0x00, 0x0A);

        EncodeToBytes(PingReqPacket.Instance).Should().Equal(0xC0, 0x00);
        EncodeToBytes(PingRespPacket.Instance).Should().Equal(0xD0, 0x00);
        EncodeToBytes(DisconnectPacket.Instance).Should().Equal(0xE0, 0x00);

        // CONNECT: "MQTT", level 4, CleanSession=1 (0x02), KeepAlive=60 (0x003C), ClientId="c1"
        var connect = new ConnectPacket { ClientId = "c1", CleanSession = true, KeepAliveSeconds = 60 };
        EncodeToBytes(connect).Should().Equal(
            0x10, 0x0E,
            0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
            0x04, 0x02, 0x00, 0x3C,
            0x00, 0x02, (byte)'c', (byte)'1');

        // SUBSCRIBE: PacketId=1, filter="a/b" QoS 1
        var subscribe = new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("a/b"), MqttQoS.AtLeastOnce)]
        };
        EncodeToBytes(subscribe).Should().Equal(
            0x82, 0x08,
            0x00, 0x01,
            0x00, 0x03, (byte)'a', (byte)'/', (byte)'b', 0x01);

        // SUBACK: PacketId=1, return codes [0x00, 0x01, 0x80]
        var subAck = new SubAckPacket
        {
            PacketId = PacketId.Parse(1),
            ReturnCodes = [SubscribeReturnCode.SuccessQoS0, SubscribeReturnCode.SuccessQoS1, SubscribeReturnCode.Failure]
        };
        EncodeToBytes(subAck).Should().Equal(0x90, 0x05, 0x00, 0x01, 0x00, 0x01, 0x80);

        // UNSUBSCRIBE: PacketId=2, filter="a/b"
        var unsubscribe = new UnsubscribePacket
        {
            PacketId = PacketId.Parse(2),
            Filters = [TopicFilter.Parse("a/b")]
        };
        EncodeToBytes(unsubscribe).Should().Equal(
            0xA2, 0x07,
            0x00, 0x02,
            0x00, 0x03, (byte)'a', (byte)'/', (byte)'b');
    }

    [Fact]
    public void TryDecode_PacketExceedsMaxPacketSize_ThrowsImmediatelyAtHeader()
    {
        // Fixed header declaring 268,435,455-byte Remaining Length without any body bytes.
        byte[] headerOnly = [0x30, 0xFF, 0xFF, 0xFF, 0x7F];
        var seq = new ReadOnlySequence<byte>(headerOnly);

        Action act = () => MqttDecoder.TryDecode(seq, out _, out _, out _, maxPacketSize: 1024);

        act.Should().Throw<NottMQ.Protocol.Exceptions.MqttProtocolException>()
            .WithMessage("*exceeds maximum allowed*");
    }

    [Fact]
    public void Encode_EmptyCollections_ThrowsMqttProtocolException()
    {
        var writer = new ArrayBufferWriter<byte>();

        Action emptySub = () => MqttEncoder.Encode(new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = []
        }, writer);
        emptySub.Should().Throw<NottMQ.Protocol.Exceptions.MqttProtocolException>();

        Action emptySubAck = () => MqttEncoder.Encode(new SubAckPacket
        {
            PacketId = PacketId.Parse(1),
            ReturnCodes = []
        }, writer);
        emptySubAck.Should().Throw<NottMQ.Protocol.Exceptions.MqttProtocolException>();

        Action emptyUnsub = () => MqttEncoder.Encode(new UnsubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Filters = []
        }, writer);
        emptyUnsub.Should().Throw<NottMQ.Protocol.Exceptions.MqttProtocolException>();
    }

    [Fact]
    public async Task Encode_ConcurrentThreads_DoNotCorruptSharedScratchBuffers()
    {
        const int threadCount = 12;
        const int iterationsPerThread = 500;
        using var startBarrier = new Barrier(threadCount);

        Task[] tasks = Enumerable.Range(0, threadCount).Select(threadIndex => Task.Run(() =>
        {
            startBarrier.SignalAndWait();
            var writer = new ArrayBufferWriter<byte>(256);

            for (int i = 0; i < iterationsPerThread; i++)
            {
                writer.ResetWrittenCount();
                byte[] payload = new byte[16 + (i % 64)];
                Array.Fill(payload, (byte)((threadIndex * 31 + i) & 0xFF));

                var expected = PublishPacket.CreateQoS1(
                    TopicName.Parse($"t{threadIndex}/msg/{i}"),
                    PacketId.Parse((ushort)((i % ushort.MaxValue) + 1)),
                    payload);

                MqttEncoder.Encode(expected, writer);

                var seq = new ReadOnlySequence<byte>(writer.WrittenMemory);
                MqttDecoder.TryDecode(ref seq, out MqttPacket? decoded).Should().BeTrue();
                seq.Length.Should().Be(0);
                decoded.Should().Be(expected);
            }
        })).ToArray();

        await Task.WhenAll(tasks);
    }

    private static byte[] EncodeToBytes(MqttPacket packet)
    {
        var writer = new ArrayBufferWriter<byte>();
        MqttEncoder.Encode(packet, writer);
        return writer.WrittenSpan.ToArray();
    }
}
