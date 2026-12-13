using FluentAssertions;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Core;

public class ClientSessionTests
{
    [Fact]
    public void TrackQoS1Publish_AllocatesNonZeroSequentialIdsAndTracksInflight()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var session = new ClientSession("c1", cleanSession: true, keepAliveSeconds: 60, new FakeClientConnection(), timeProvider: time);

        PublishPacket p1 = session.TrackQoS1Publish(TopicName.Parse("a/1"), "one"u8.ToArray());
        PublishPacket p2 = session.TrackQoS1Publish(TopicName.Parse("a/2"), "two"u8.ToArray());

        p1.PacketId.Should().Be(PacketId.Parse(1));
        p2.PacketId.Should().Be(PacketId.Parse(2));
        p1.Duplicate.Should().BeFalse();
        p1.Retain.Should().BeFalse();
        session.InflightQoS1Count.Should().Be(2);
    }

    [Fact]
    public void AcknowledgePubAck_RemovesInflightEntry()
    {
        var session = new ClientSession("c1", cleanSession: true, keepAliveSeconds: 60, new FakeClientConnection());
        PublishPacket packet = session.TrackQoS1Publish(TopicName.Parse("a/1"), "one"u8.ToArray());

        session.AcknowledgePubAck(packet.PacketId!.Value).Should().BeTrue();
        session.AcknowledgePubAck(packet.PacketId!.Value).Should().BeFalse();
        session.InflightQoS1Count.Should().Be(0);
    }

    [Fact]
    public void CollectDueQoS1Retries_ReturnsDupPacketsAfterIntervalAndDropsAfterMaxRetries()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var time = new FakeTimeProvider(start);
        var session = new ClientSession("c1", cleanSession: true, keepAliveSeconds: 60, new FakeClientConnection(), timeProvider: time);

        PublishPacket original = session.TrackQoS1Publish(TopicName.Parse("sensors/temp"), "42"u8.ToArray());
        var retryInterval = TimeSpan.FromSeconds(5);

        // Before interval expires -> nothing due.
        session.CollectDueQoS1Retries(start.UtcDateTime.AddSeconds(4), retryInterval, maxRetries: 2)
            .Should().BeEmpty();

        // Retry 1
        IReadOnlyList<PublishPacket> retry1 = session.CollectDueQoS1Retries(
            start.UtcDateTime.AddSeconds(5), retryInterval, maxRetries: 2);
        retry1.Should().ContainSingle();
        retry1[0].PacketId.Should().Be(original.PacketId);
        retry1[0].Duplicate.Should().BeTrue();

        // Retry 2
        IReadOnlyList<PublishPacket> retry2 = session.CollectDueQoS1Retries(
            start.UtcDateTime.AddSeconds(10), retryInterval, maxRetries: 2);
        retry2.Should().ContainSingle();
        retry2[0].Duplicate.Should().BeTrue();

        // Past maxRetries (2) -> dropped from inflight.
        IReadOnlyList<PublishPacket> retry3 = session.CollectDueQoS1Retries(
            start.UtcDateTime.AddSeconds(15), retryInterval, maxRetries: 2);
        retry3.Should().BeEmpty();
        session.InflightQoS1Count.Should().Be(0);
    }

    [Fact]
    public void CollectDueQoS1Retries_NonPositiveInterval_ReturnsEmpty()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var time = new FakeTimeProvider(start);
        var session = new ClientSession("c1", cleanSession: true, keepAliveSeconds: 60, new FakeClientConnection(), timeProvider: time);

        session.TrackQoS1Publish(TopicName.Parse("sensors/temp"), "42"u8.ToArray());

        session.CollectDueQoS1Retries(start.UtcDateTime.AddMinutes(5), TimeSpan.Zero, maxRetries: 3).Should().BeEmpty();
        session.CollectDueQoS1Retries(start.UtcDateTime.AddMinutes(5), TimeSpan.FromSeconds(-1), maxRetries: 3).Should().BeEmpty();
        session.InflightQoS1Count.Should().Be(1);
    }

    [Fact]
    public void CollectDueQoS1Retries_RetriedPacketHasRetainFalse()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var time = new FakeTimeProvider(start);
        var session = new ClientSession("c1", cleanSession: true, keepAliveSeconds: 60, new FakeClientConnection(), timeProvider: time);

        session.TrackQoS1Publish(TopicName.Parse("sensors/temp"), "42"u8.ToArray());

        IReadOnlyList<PublishPacket> retries = session.CollectDueQoS1Retries(
            start.UtcDateTime.AddSeconds(5), TimeSpan.FromSeconds(5), maxRetries: 1);

        retries.Should().ContainSingle();
        retries[0].Retain.Should().BeFalse();
        retries[0].QualityOfService.Should().Be(MqttQoS.AtLeastOnce);
    }

    [Fact]
    public void HasKeepAliveExpired_ZeroKeepAlive_NeverExpires()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var session = new ClientSession("c1", cleanSession: true, keepAliveSeconds: 0, new FakeClientConnection(), connectedAtUtc: start.UtcDateTime);

        session.HasKeepAliveExpired(start.UtcDateTime.AddHours(1), 1.5).Should().BeFalse();
    }

    [Fact]
    public void HasKeepAliveExpired_RespectsStrictGreaterThanBoundary()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var session = new ClientSession("c1", cleanSession: true, keepAliveSeconds: 10, new FakeClientConnection(), connectedAtUtc: start.UtcDateTime);

        // 10 * 1.5 = 15s: at exact 15s it is not expired; at > 15s it is expired.
        session.HasKeepAliveExpired(start.UtcDateTime.AddSeconds(15), 1.5).Should().BeFalse();
        session.HasKeepAliveExpired(start.UtcDateTime.AddSeconds(15.001), 1.5).Should().BeTrue();
    }

    [Fact]
    public void Constructor_AndTrackQoS1Publish_ValidateArguments()
    {
        Action nullConn = () => _ = new ClientSession("c1", true, 60, null!);
        Action emptyId = () => _ = new ClientSession(string.Empty, true, 60, new FakeClientConnection());
        var session = new ClientSession("c1", true, 60, new FakeClientConnection());
        Action nullTopic = () => _ = session.TrackQoS1Publish(null!, ReadOnlyMemory<byte>.Empty);

        nullConn.Should().Throw<ArgumentNullException>();
        emptyId.Should().Throw<ArgumentException>();
        nullTopic.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public void Properties_AndBrokerOptionsDefaults_AreExposed()
    {
        var connectedAt = new DateTime(2026, 2, 1, 12, 0, 0, DateTimeKind.Utc);
        var session = new ClientSession("c-props", cleanSession: false, keepAliveSeconds: 30, new FakeClientConnection(), connectedAtUtc: connectedAt);

        session.CleanSession.Should().BeFalse();
        session.LastActivityUtc.Should().Be(connectedAt);

        var options = new NottMQ.Core.Configuration.BrokerOptions();
        options.Host.Should().Be(System.Net.IPAddress.Any);
        options.Port.Should().Be(1883);
        options.MaxPacketSize.Should().Be(1_048_576);
        options.KeepAliveMultiplier.Should().Be(1.5);
        options.ConnectTimeout.Should().Be(TimeSpan.FromSeconds(10));
        options.KeepAliveCheckInterval.Should().Be(TimeSpan.FromMilliseconds(250));
        options.QoS1RetryInterval.Should().Be(TimeSpan.FromSeconds(5));
        options.QoS1RetryCheckInterval.Should().Be(TimeSpan.FromMilliseconds(250));
        options.QoS1MaxRetries.Should().Be(3);
    }

    [Fact]
    public void TrackQoS1Publish_WhenAllPacketIdsInflight_ThrowsInvalidOperationException()
    {
        var session = new ClientSession("c-full", cleanSession: true, keepAliveSeconds: 0, new FakeClientConnection());
        TopicName topic = TopicName.Parse("a/b");

        for (int i = 0; i < ushort.MaxValue; i++)
        {
            session.TrackQoS1Publish(topic, ReadOnlyMemory<byte>.Empty);
        }

        Action act = () => session.TrackQoS1Publish(topic, ReadOnlyMemory<byte>.Empty);
        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Will_IsStoredClearedOnCleanDisconnectAndConsumedAtMostOnce()
    {
        var will = new MqttWill(TopicName.Parse("devices/c1/status"), "offline"u8.ToArray(), MqttQoS.AtLeastOnce, Retain: true);

        var session1 = new ClientSession("c1", cleanSession: true, keepAliveSeconds: 0, new FakeClientConnection(), will: will);
        session1.Will.Should().Be(will);
        session1.ConsumeWill().Should().Be(will);
        session1.Will.Should().BeNull();
        session1.ConsumeWill().Should().BeNull();

        var session2 = new ClientSession("c2", cleanSession: true, keepAliveSeconds: 0, new FakeClientConnection(), will: will);
        session2.MarkCleanDisconnect();
        session2.IsCleanDisconnect.Should().BeTrue();
        session2.Will.Should().BeNull();
        session2.ConsumeWill().Should().BeNull();
    }
}
