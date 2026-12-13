using System.Text;
using FluentAssertions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Protocol;

public class PacketEqualityTests
{
    [Fact]
    public void ConnectPacket_WillAndCredentials_EqualityChecksAllFields()
    {
        var will = new MqttWill(TopicName.Parse("a/b"), "msg"u8.ToArray(), MqttQoS.AtLeastOnce, Retain: true);
        will.Equals(will).Should().BeTrue();
        will.Equals(null as MqttWill).Should().BeFalse();
        will.Equals(will with { Topic = TopicName.Parse("a/c") }).Should().BeFalse();
        will.Equals(will with { QoS = MqttQoS.AtMostOnce }).Should().BeFalse();
        will.Equals(will with { Retain = false }).Should().BeFalse();
        will.Equals(will with { Message = "other"u8.ToArray() }).Should().BeFalse();
        will.Equals(new MqttWill(TopicName.Parse("a/b"), "msg"u8.ToArray(), MqttQoS.AtLeastOnce, Retain: true))
            .Should().BeTrue();
        will.GetHashCode().Should().Be(
            new MqttWill(TopicName.Parse("a/b"), "msg"u8.ToArray(), MqttQoS.AtLeastOnce, Retain: true).GetHashCode());

        var creds = new MqttCredentials("user", "pass"u8.ToArray());
        creds.Equals(creds).Should().BeTrue();
        creds.Equals(null as MqttCredentials).Should().BeFalse();
        creds.Equals(creds with { Username = "other" }).Should().BeFalse();
        creds.Equals(creds with { Password = null }).Should().BeFalse();
        creds.Equals(creds with { Password = "diff"u8.ToArray() }).Should().BeFalse();
        creds.Equals(new MqttCredentials("user", "pass"u8.ToArray())).Should().BeTrue();
        creds.GetHashCode().Should().Be(new MqttCredentials("user", "pass"u8.ToArray()).GetHashCode());
        new MqttCredentials("user", null).Equals(new MqttCredentials("user", null)).Should().BeTrue();
        new MqttCredentials("user", null).Equals(creds).Should().BeFalse();
    }

    [Fact]
    public void PublishPacket_EqualityChecksAllFields()
    {
        var basePkt = PublishPacket.CreateQoS1(
            TopicName.Parse("t/1"),
            PacketId.Parse(10),
            "hello"u8.ToArray(),
            duplicate: true,
            retain: true);

        basePkt.Equals(basePkt).Should().BeTrue();
        basePkt.Equals(null as PublishPacket).Should().BeFalse();
        basePkt.Equals(PublishPacket.CreateQoS1(TopicName.Parse("t/2"), PacketId.Parse(10), "hello"u8.ToArray(), true, true)).Should().BeFalse();
        basePkt.Equals(PublishPacket.CreateQoS1(TopicName.Parse("t/1"), PacketId.Parse(11), "hello"u8.ToArray(), true, true)).Should().BeFalse();
        basePkt.Equals(PublishPacket.CreateQoS0(TopicName.Parse("t/1"), "hello"u8.ToArray(), true)).Should().BeFalse();
        basePkt.Equals(PublishPacket.CreateQoS1(TopicName.Parse("t/1"), PacketId.Parse(10), "hello"u8.ToArray(), false, true)).Should().BeFalse();
        basePkt.Equals(PublishPacket.CreateQoS1(TopicName.Parse("t/1"), PacketId.Parse(10), "hello"u8.ToArray(), true, false)).Should().BeFalse();
        basePkt.Equals(PublishPacket.CreateQoS1(TopicName.Parse("t/1"), PacketId.Parse(10), "world"u8.ToArray(), true, true)).Should().BeFalse();

        var clone = PublishPacket.CreateQoS1(TopicName.Parse("t/1"), PacketId.Parse(10), "hello"u8.ToArray(), true, true);
        basePkt.Equals(clone).Should().BeTrue();
        basePkt.GetHashCode().Should().Be(clone.GetHashCode());
        PublishPacket.CreateQoS0(TopicName.Parse("t/1")).GetHashCode()
            .Should().Be(PublishPacket.CreateQoS0(TopicName.Parse("t/1")).GetHashCode());

        basePkt.GetHashCode().Should().NotBe(PublishPacket.CreateQoS1(TopicName.Parse("t/2"), PacketId.Parse(10), "hello"u8.ToArray(), true, true).GetHashCode());
        basePkt.GetHashCode().Should().NotBe(PublishPacket.CreateQoS1(TopicName.Parse("t/1"), PacketId.Parse(11), "hello"u8.ToArray(), true, true).GetHashCode());
        basePkt.GetHashCode().Should().NotBe(PublishPacket.CreateQoS0(TopicName.Parse("t/1"), "hello"u8.ToArray(), true).GetHashCode());
        basePkt.GetHashCode().Should().NotBe(PublishPacket.CreateQoS1(TopicName.Parse("t/1"), PacketId.Parse(10), "hello"u8.ToArray(), false, true).GetHashCode());
        basePkt.GetHashCode().Should().NotBe(PublishPacket.CreateQoS1(TopicName.Parse("t/1"), PacketId.Parse(10), "hello"u8.ToArray(), true, false).GetHashCode());
        basePkt.GetHashCode().Should().NotBe(PublishPacket.CreateQoS1(TopicName.Parse("t/1"), PacketId.Parse(10), "world"u8.ToArray(), true, true).GetHashCode());
        basePkt.GetHashCode().Should().NotBe(PublishPacket.CreateQoS1(TopicName.Parse("t/1"), PacketId.Parse(10), "h"u8.ToArray(), true, true).GetHashCode());

        Action nullQoS0 = () => PublishPacket.CreateQoS0(null!);
        nullQoS0.Should().Throw<ArgumentNullException>();
        Action nullQoS1 = () => PublishPacket.CreateQoS1(null!, PacketId.Parse(1));
        nullQoS1.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public void Subscribe_SubAck_Unsubscribe_EqualityChecksAllFields()
    {
        var sub = new SubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Subscriptions = [new TopicSubscription(TopicFilter.Parse("a/b"), MqttQoS.AtLeastOnce)]
        };
        sub.Equals(sub).Should().BeTrue();
        sub.Equals(null as SubscribePacket).Should().BeFalse();
        sub.Equals(sub with { PacketId = PacketId.Parse(2) }).Should().BeFalse();
        sub.Equals(sub with { Subscriptions = [new TopicSubscription(TopicFilter.Parse("a/c"), MqttQoS.AtLeastOnce)] }).Should().BeFalse();
        sub.GetHashCode().Should().Be((sub with { }).GetHashCode());

        var subAck = new SubAckPacket
        {
            PacketId = PacketId.Parse(1),
            ReturnCodes = [SubscribeReturnCode.SuccessQoS1]
        };
        subAck.Equals(subAck).Should().BeTrue();
        subAck.Equals(null as SubAckPacket).Should().BeFalse();
        subAck.Equals(subAck with { PacketId = PacketId.Parse(2) }).Should().BeFalse();
        subAck.Equals(subAck with { ReturnCodes = [SubscribeReturnCode.Failure] }).Should().BeFalse();
        subAck.GetHashCode().Should().Be((subAck with { }).GetHashCode());

        var unsub = new UnsubscribePacket
        {
            PacketId = PacketId.Parse(1),
            Filters = [TopicFilter.Parse("a/b")]
        };
        unsub.Equals(unsub).Should().BeTrue();
        unsub.Equals(null as UnsubscribePacket).Should().BeFalse();
        unsub.Equals(unsub with { PacketId = PacketId.Parse(2) }).Should().BeFalse();
        unsub.Equals(unsub with { Filters = [TopicFilter.Parse("a/c")] }).Should().BeFalse();
        unsub.GetHashCode().Should().Be((unsub with { }).GetHashCode());
    }

    [Fact]
    public void PacketType_Properties_ReturnExpectedValues()
    {
        new ConnectPacket { ClientId = "c1" }.PacketType.Should().Be(PacketType.Connect);
        new PubAckPacket { PacketId = PacketId.Parse(1) }.PacketType.Should().Be(PacketType.PubAck);
        new SubscribePacket { PacketId = PacketId.Parse(1), Subscriptions = [] }.PacketType.Should().Be(PacketType.Subscribe);
        new UnsubscribePacket { PacketId = PacketId.Parse(1), Filters = [] }.PacketType.Should().Be(PacketType.Unsubscribe);
        PingReqPacket.Instance.PacketType.Should().Be(PacketType.PingReq);
        DisconnectPacket.Instance.PacketType.Should().Be(PacketType.Disconnect);
    }
}
