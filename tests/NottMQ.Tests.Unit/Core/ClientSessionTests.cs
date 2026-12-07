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
}
