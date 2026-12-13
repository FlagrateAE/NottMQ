using System.Text;
using FluentAssertions;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Core;

public class PersistentSessionStateTests
{
    [Fact]
    public void TryEnqueueOfflineQoS1_AndDrain_PreservesFifoOrderAndAllocatesPacketIds()
    {
        var state = new PersistentSessionState("client-1", cleanSession: false);
        TopicName topic = TopicName.Parse("sensors/temp");

        state.TryEnqueueOfflineQoS1(topic, "m1"u8.ToArray(), maxMessages: 10, maxBytes: 1024).Should().BeTrue();
        state.TryEnqueueOfflineQoS1(topic, "m2"u8.ToArray(), maxMessages: 10, maxBytes: 1024).Should().BeTrue();
        state.TryEnqueueOfflineQoS1(topic, "m3"u8.ToArray(), maxMessages: 10, maxBytes: 1024).Should().BeTrue();

        state.OfflineQueuedCount.Should().Be(3);
        state.OfflineQueuedBytes.Should().Be(6);

        IReadOnlyList<PublishPacket> drained = state.DrainOfflineQoS1ToInflight();

        drained.Should().HaveCount(3);
        drained.Select(p => Encoding.UTF8.GetString(p.Payload.Span)).Should().Equal("m1", "m2", "m3");
        drained.Should().OnlyContain(p => p.QualityOfService == MqttQoS.AtLeastOnce && !p.Duplicate && p.PacketId.HasValue);
        drained.Select(p => p.PacketId!.Value.Value).Distinct().Should().HaveCount(3);

        state.OfflineQueuedCount.Should().Be(0);
        state.OfflineQueuedBytes.Should().Be(0);
        state.InflightQoS1Count.Should().Be(3);
    }

    [Fact]
    public void TryEnqueueOfflineQoS1_WhenMessageCountExceeded_DropsOldestMessages()
    {
        var state = new PersistentSessionState("client-1", cleanSession: false);
        TopicName topic = TopicName.Parse("a/b");

        for (int i = 1; i <= 4; i++)
        {
            state.TryEnqueueOfflineQoS1(topic, Encoding.UTF8.GetBytes($"msg-{i}"), maxMessages: 2, maxBytes: 1024)
                .Should().BeTrue();
        }

        state.OfflineQueuedCount.Should().Be(2);
        IReadOnlyList<PublishPacket> drained = state.DrainOfflineQoS1ToInflight();
        drained.Select(p => Encoding.UTF8.GetString(p.Payload.Span)).Should().Equal("msg-3", "msg-4");
    }

    [Fact]
    public void TryEnqueueOfflineQoS1_WhenByteCapExceeded_DropsOldestUntilItFits()
    {
        var state = new PersistentSessionState("client-1", cleanSession: false);
        TopicName topic = TopicName.Parse("a/b");

        state.TryEnqueueOfflineQoS1(topic, new byte[4], maxMessages: 10, maxBytes: 6).Should().BeTrue();
        state.TryEnqueueOfflineQoS1(topic, new byte[2], maxMessages: 10, maxBytes: 6).Should().BeTrue();
        state.OfflineQueuedBytes.Should().Be(6);

        // Adding 3 bytes must evict the 4-byte message, leaving 2 + 3 = 5 bytes.
        state.TryEnqueueOfflineQoS1(topic, new byte[3], maxMessages: 10, maxBytes: 6).Should().BeTrue();

        state.OfflineQueuedCount.Should().Be(2);
        state.OfflineQueuedBytes.Should().Be(5);
        IReadOnlyList<PublishPacket> drained = state.DrainOfflineQoS1ToInflight();
        drained.Select(p => p.Payload.Length).Should().Equal(2, 3);
    }

    [Fact]
    public void TryEnqueueOfflineQoS1_SingleMessageLargerThanMaxBytes_IsDropped()
    {
        var state = new PersistentSessionState("client-1", cleanSession: false);
        TopicName topic = TopicName.Parse("a/b");
        state.TryEnqueueOfflineQoS1(topic, new byte[4], maxMessages: 10, maxBytes: 5).Should().BeTrue();

        state.TryEnqueueOfflineQoS1(topic, new byte[6], maxMessages: 10, maxBytes: 5).Should().BeFalse();

        state.OfflineQueuedCount.Should().Be(1);
        state.OfflineQueuedBytes.Should().Be(4);
    }

    [Fact]
    public void GetInflightPacketsForReconnect_SetsDupAndPreservesPacketIdsUntilAcked()
    {
        var clock = new FakeTimeProvider(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
        var state = new PersistentSessionState("client-1", cleanSession: false, clock);
        TopicName topic = TopicName.Parse("a/b");

        PublishPacket p1 = state.TrackQoS1Publish(topic, "one"u8.ToArray());
        PublishPacket p2 = state.TrackQoS1Publish(topic, "two"u8.ToArray());
        state.AcknowledgePubAck(p1.PacketId!.Value).Should().BeTrue();

        clock.Advance(TimeSpan.FromSeconds(30));
        IReadOnlyList<PublishPacket> reconnectPackets = state.GetInflightPacketsForReconnect();

        reconnectPackets.Should().ContainSingle();
        reconnectPackets[0].PacketId.Should().Be(p2.PacketId);
        reconnectPackets[0].Duplicate.Should().BeTrue();
        Encoding.UTF8.GetString(reconnectPackets[0].Payload.Span).Should().Be("two");

        // Retry timer was reset at reconnect, so immediate retry check yields nothing.
        state.CollectDueQoS1Retries(clock.GetUtcNow().UtcDateTime, TimeSpan.FromSeconds(5), maxRetries: 3)
            .Should().BeEmpty();

        state.AcknowledgePubAck(p2.PacketId!.Value).Should().BeTrue();
        state.GetInflightPacketsForReconnect().Should().BeEmpty();
    }

    [Fact]
    public void MarkDisconnected_AndMarkReconnected_TracksDisconnectedTimestamp()
    {
        var start = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var clock = new FakeTimeProvider(start);
        var state = new PersistentSessionState("client-1", cleanSession: false, clock);

        state.DisconnectedAtUtc.Should().BeNull();

        clock.Advance(TimeSpan.FromSeconds(5));
        state.MarkDisconnected();
        state.DisconnectedAtUtc.Should().Be(start.AddSeconds(5));

        state.MarkReconnected();
        state.DisconnectedAtUtc.Should().BeNull();
    }

    [Fact]
    public void CollectDueQoS1Retries_AndReconnectRedelivery_PreserveRetainFlag()
    {
        var clock = new FakeTimeProvider(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
        var state = new PersistentSessionState("client-1", cleanSession: false, clock);
        TopicName topic = TopicName.Parse("sensors/temp");

        PublishPacket retained = state.TrackQoS1Publish(topic, "22C"u8.ToArray(), retain: true);
        PublishPacket regular = state.TrackQoS1Publish(topic, "23C"u8.ToArray(), retain: false);

        clock.Advance(TimeSpan.FromSeconds(10));
        IReadOnlyList<PublishPacket> retries = state.CollectDueQoS1Retries(
            clock.GetUtcNow().UtcDateTime,
            TimeSpan.FromSeconds(5),
            maxRetries: 3);

        retries.Should().HaveCount(2);
        retries.Single(p => p.PacketId == retained.PacketId).Retain.Should().BeTrue();
        retries.Single(p => p.PacketId == retained.PacketId).Duplicate.Should().BeTrue();
        retries.Single(p => p.PacketId == regular.PacketId).Retain.Should().BeFalse();
        retries.Single(p => p.PacketId == regular.PacketId).Duplicate.Should().BeTrue();

        IReadOnlyList<PublishPacket> reconnectPackets = state.GetInflightPacketsForReconnect();
        reconnectPackets.Should().HaveCount(2);
        reconnectPackets.Single(p => p.PacketId == retained.PacketId).Retain.Should().BeTrue();
        reconnectPackets.Single(p => p.PacketId == retained.PacketId).Duplicate.Should().BeTrue();
        reconnectPackets.Single(p => p.PacketId == regular.PacketId).Retain.Should().BeFalse();
        reconnectPackets.Single(p => p.PacketId == regular.PacketId).Duplicate.Should().BeTrue();
    }

    [Fact]
    public void TryTrackQoS1Publish_AndDrainOffline_WhenPacketIdsExhausted_HandleGracefullyWithoutLosingQueue()
    {
        var state = new PersistentSessionState("client-1", cleanSession: false);
        TopicName topic = TopicName.Parse("bulk/t");

        for (int i = 0; i < ushort.MaxValue; i++)
        {
            state.TryTrackQoS1Publish(topic, ReadOnlyMemory<byte>.Empty, out _).Should().BeTrue();
        }

        state.TryTrackQoS1Publish(topic, "overflow"u8.ToArray(), out PublishPacket? overflow).Should().BeFalse();
        overflow.Should().BeNull();

        state.TryEnqueueOfflineQoS1(topic, "queued-1"u8.ToArray(), maxMessages: 10, maxBytes: 1024).Should().BeTrue();
        state.TryEnqueueOfflineQoS1(topic, "queued-2"u8.ToArray(), maxMessages: 10, maxBytes: 1024).Should().BeTrue();

        // Full inflight table: drain returns empty without dropping queued offline messages.
        state.DrainOfflineQoS1ToInflight().Should().BeEmpty();
        state.OfflineQueuedCount.Should().Be(2);

        // Free one PacketId: drain moves exactly the oldest offline message and keeps the second.
        state.AcknowledgePubAck(PacketId.Parse(1)).Should().BeTrue();
        IReadOnlyList<PublishPacket> partial = state.DrainOfflineQoS1ToInflight();
        partial.Should().ContainSingle();
        Encoding.UTF8.GetString(partial[0].Payload.Span).Should().Be("queued-1");
        state.OfflineQueuedCount.Should().Be(1);
    }
}
