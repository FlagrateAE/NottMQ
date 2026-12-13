using FsCheck;
using FsCheck.Fluent;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Pbt;

public static class MqttPacketGenerators
{
    private static readonly string[] TopicSegments =
    [
        "home", "office", "sensor", "temp", "humidity", "light",
        "power", "device1", "device2", "status", "data", "metrics",
        "", "температура", "温度"
    ];

    private static readonly Gen<string> ValidTopicGen =
        Gen.OneOf(
            Gen.Elements("$SYS/uptime", "$SYS/broker/clients", "$metrics/load"),
            from seg1 in Gen.Elements(TopicSegments)
            where seg1.Length > 0
            select seg1,
            from seg1 in Gen.Elements(TopicSegments)
            from seg2 in Gen.Elements(TopicSegments)
            select $"{seg1}/{seg2}",
            from seg1 in Gen.Elements(TopicSegments)
            from seg2 in Gen.Elements(TopicSegments)
            from seg3 in Gen.Elements(TopicSegments)
            select $"{seg1}/{seg2}/{seg3}");

    private static readonly Gen<string> ValidFilterGen =
        Gen.OneOf(
            ValidTopicGen,
            Gen.Elements("#", "+", "+/+", "home/+/status", "home/#", "+/temp/#", "$SYS/#", "$SYS/+/count"));

    private static readonly Gen<PacketId> PacketIdGen =
        Gen.Frequency(
            (1, Gen.Constant(PacketId.Parse(1))),
            (1, Gen.Constant(PacketId.Parse(ushort.MaxValue))),
            (8, Gen.Choose(1, (int)ushort.MaxValue).Select(x => PacketId.Parse((ushort)x))));

    private static readonly Gen<string> SafeStringGen =
        from id in Gen.Choose(1, 10000)
        from prefix in Gen.Elements("client_", "node_", "device_", "user_", "клієнт_", "端末_")
        select $"{prefix}{id}";

    private static readonly Gen<bool> BoolGen = Gen.Elements(true, false);
    private static readonly Gen<byte> ByteGen = Gen.Choose(0, 255).Select(x => (byte)x);

    public static Arbitrary<PublishPacket> PublishPackets()
    {
        var payloadLengthGen = Gen.OneOf(
            Gen.Choose(0, 64),
            Gen.Choose(128, 260),
            Gen.Choose(16_384, 16_500));

        var gen = from topic in ValidTopicGen
                  from qos in Gen.Elements(MqttQoS.AtMostOnce, MqttQoS.AtLeastOnce)
                  from packetId in PacketIdGen
                  from dup in BoolGen
                  from retain in BoolGen
                  from payloadLength in payloadLengthGen
                  from payloadBytes in Gen.ListOf(ByteGen, payloadLength)
                  select qos == MqttQoS.AtMostOnce
                      ? PublishPacket.CreateQoS0(TopicName.Parse(topic), payloadBytes.ToArray(), retain)
                      : PublishPacket.CreateQoS1(TopicName.Parse(topic), packetId, payloadBytes.ToArray(), dup, retain);

        return Arb.From(gen, ShrinkPublish);
    }

    private static IEnumerable<PublishPacket> ShrinkPublish(PublishPacket packet)
    {
        if (packet.Payload.Length > 0)
        {
            ReadOnlyMemory<byte> half = packet.Payload[..(packet.Payload.Length / 2)];
            yield return packet.QualityOfService == MqttQoS.AtMostOnce
                ? PublishPacket.CreateQoS0(packet.Topic, ReadOnlyMemory<byte>.Empty, packet.Retain)
                : PublishPacket.CreateQoS1(packet.Topic, packet.PacketId!.Value, ReadOnlyMemory<byte>.Empty, packet.Duplicate, packet.Retain);
            if (half.Length > 0)
            {
                yield return packet.QualityOfService == MqttQoS.AtMostOnce
                    ? PublishPacket.CreateQoS0(packet.Topic, half, packet.Retain)
                    : PublishPacket.CreateQoS1(packet.Topic, packet.PacketId!.Value, half, packet.Duplicate, packet.Retain);
            }
        }
    }

    public static Arbitrary<ConnectPacket> ConnectPackets()
    {
        var willGen = from hasWill in BoolGen
                      from topic in ValidTopicGen
                      from qos in Gen.Elements(MqttQoS.AtMostOnce, MqttQoS.AtLeastOnce)
                      from retain in BoolGen
                      from msgLen in Gen.Choose(0, 64)
                      from msgBytes in Gen.ListOf(ByteGen, msgLen)
                      select hasWill
                          ? new MqttWill(TopicName.Parse(topic), msgBytes.ToArray(), qos, retain)
                          : null;

        var credsGen = from hasAuth in BoolGen
                       from hasPass in BoolGen
                       from username in SafeStringGen
                       from passLen in Gen.Choose(0, 32)
                       from passBytes in Gen.ListOf(ByteGen, passLen)
                       select hasAuth
                           ? new MqttCredentials(username, hasPass ? passBytes.ToArray() : null)
                           : null;

        var clientIdGen = Gen.Frequency(
            (1, Gen.Constant(string.Empty)),
            (7, SafeStringGen));

        var gen = from clientId in clientIdGen
                  from cleanSession in BoolGen
                  from keepAlive in Gen.Choose(0, 3600).Select(x => (ushort)x)
                  from will in willGen
                  from creds in credsGen
                  select new ConnectPacket
                  {
                      ClientId = clientId,
                      CleanSession = clientId.Length == 0 || cleanSession,
                      KeepAliveSeconds = keepAlive,
                      Credentials = creds,
                      Will = will
                  };

        return Arb.From(gen, ShrinkConnect);
    }

    private static IEnumerable<ConnectPacket> ShrinkConnect(ConnectPacket packet)
    {
        if (packet.Will is not null) yield return packet with { Will = null };
        if (packet.Credentials is not null) yield return packet with { Credentials = null };
    }

    public static Arbitrary<ConnAckPacket> ConnAckPackets()
    {
        var gen = from sessionPresent in BoolGen
                  from returnCode in Gen.Elements(
                      ConnectReturnCode.Accepted,
                      ConnectReturnCode.UnacceptableProtocolVersion,
                      ConnectReturnCode.IdentifierRejected,
                      ConnectReturnCode.ServerUnavailable,
                      ConnectReturnCode.BadUsernameOrPassword,
                      ConnectReturnCode.NotAuthorized)
                  select new ConnAckPacket
                  {
                      SessionPresent = returnCode == ConnectReturnCode.Accepted && sessionPresent,
                      ReturnCode = returnCode
                  };

        return Arb.From(gen);
    }

    public static Arbitrary<PubAckPacket> PubAckPackets()
    {
        var gen = from packetId in PacketIdGen
                  select new PubAckPacket { PacketId = packetId };

        return Arb.From(gen);
    }

    public static Arbitrary<SubscribePacket> SubscribePackets()
    {
        var topicSubGen = from filter in ValidFilterGen
                          from qos in Gen.Elements(MqttQoS.AtMostOnce, MqttQoS.AtLeastOnce, MqttQoS.ExactlyOnce)
                          select new TopicSubscription(TopicFilter.Parse(filter), qos);

        var gen = from packetId in PacketIdGen
                  from count in Gen.Choose(1, 4)
                  from subs in Gen.ListOf(topicSubGen, count)
                  select new SubscribePacket
                  {
                      PacketId = packetId,
                      Subscriptions = subs.ToList()
                  };

        return Arb.From(gen, p => p.Subscriptions.Count > 1
            ? [p with { Subscriptions = [p.Subscriptions[0]] }]
            : []);
    }

    public static Arbitrary<SubAckPacket> SubAckPackets()
    {
        var returnCodeGen = Gen.Elements(
            SubscribeReturnCode.SuccessQoS0,
            SubscribeReturnCode.SuccessQoS1,
            SubscribeReturnCode.Failure);

        var gen = from packetId in PacketIdGen
                  from count in Gen.Choose(1, 4)
                  from codes in Gen.ListOf(returnCodeGen, count)
                  select new SubAckPacket
                  {
                      PacketId = packetId,
                      ReturnCodes = codes.ToList()
                  };

        return Arb.From(gen, p => p.ReturnCodes.Count > 1
            ? [p with { ReturnCodes = [p.ReturnCodes[0]] }]
            : []);
    }

    public static Arbitrary<UnsubscribePacket> UnsubscribePackets()
    {
        var gen = from packetId in PacketIdGen
                  from count in Gen.Choose(1, 4)
                  from filters in Gen.ListOf(ValidFilterGen, count)
                  select new UnsubscribePacket
                  {
                      PacketId = packetId,
                      Filters = filters.Select(TopicFilter.Parse).ToList()
                  };

        return Arb.From(gen, p => p.Filters.Count > 1
            ? [p with { Filters = [p.Filters[0]] }]
            : []);
    }

    public static Arbitrary<UnsubAckPacket> UnsubAckPackets()
    {
        var gen = from packetId in PacketIdGen
                  select new UnsubAckPacket { PacketId = packetId };

        return Arb.From(gen);
    }

    public static Arbitrary<MqttPacket> MqttPackets()
    {
        var gen = Gen.OneOf(
            PublishPackets().Generator.Select(p => (MqttPacket)p),
            ConnectPackets().Generator.Select(p => (MqttPacket)p),
            ConnAckPackets().Generator.Select(p => (MqttPacket)p),
            PubAckPackets().Generator.Select(p => (MqttPacket)p),
            SubscribePackets().Generator.Select(p => (MqttPacket)p),
            SubAckPackets().Generator.Select(p => (MqttPacket)p),
            UnsubscribePackets().Generator.Select(p => (MqttPacket)p),
            UnsubAckPackets().Generator.Select(p => (MqttPacket)p),
            Gen.Constant<MqttPacket>(PingReqPacket.Instance),
            Gen.Constant<MqttPacket>(PingRespPacket.Instance),
            Gen.Constant<MqttPacket>(DisconnectPacket.Instance)
        );

        return Arb.From(gen);
    }
}
