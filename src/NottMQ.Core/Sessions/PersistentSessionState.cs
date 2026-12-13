using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Sessions;

/// <summary>
/// Holds durable MQTT session state (session identity, in-flight QoS 1 tracking, and bounded
/// offline QoS 1 queue) that survives network disconnects for <c>CleanSession = 0</c> clients.
/// </summary>
public sealed class PersistentSessionState
{
    private readonly record struct InflightQoS1Message(
        PublishPacket Packet,
        DateTime SentAtUtc,
        int RetryCount);

    private readonly record struct OfflineQueuedMessage(
        TopicName Topic,
        ReadOnlyMemory<byte> Payload);

    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<ushort, InflightQoS1Message> _inflightQoS1 = new();
    private readonly Lock _offlineLock = new();
    private readonly Queue<OfflineQueuedMessage> _offlineQueue = new();
    private long _offlineQueuedBytes;
    private long _disconnectedAtTicks = -1;
    private int _nextPacketId;

    public PersistentSessionState(
        string clientId,
        bool cleanSession,
        TimeProvider? timeProvider = null,
        DateTime? createdAtUtc = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(clientId);

        _timeProvider = timeProvider ?? TimeProvider.System;
        Id = SessionId.New(clientId);
        CleanSession = cleanSession;
        CreatedAtUtc = createdAtUtc ?? _timeProvider.GetUtcNow().UtcDateTime;
    }

    public SessionId Id { get; }
    public string ClientId => Id.ClientId;
    public bool CleanSession { get; }
    public DateTime CreatedAtUtc { get; }

    public DateTime? DisconnectedAtUtc
    {
        get
        {
            long ticks = Volatile.Read(ref _disconnectedAtTicks);
            return ticks < 0 ? null : new DateTime(ticks, DateTimeKind.Utc);
        }
    }

    public int InflightQoS1Count => _inflightQoS1.Count;

    public int OfflineQueuedCount
    {
        get
        {
            lock (_offlineLock)
            {
                return _offlineQueue.Count;
            }
        }
    }

    public long OfflineQueuedBytes
    {
        get
        {
            lock (_offlineLock)
            {
                return _offlineQueuedBytes;
            }
        }
    }

    public void MarkDisconnected()
    {
        Volatile.Write(ref _disconnectedAtTicks, _timeProvider.GetUtcNow().UtcDateTime.Ticks);
    }

    public void MarkReconnected()
    {
        Volatile.Write(ref _disconnectedAtTicks, -1);
    }

    /// <summary>
    /// Attempts to allocate a non-zero PacketId, create a QoS 1 PUBLISH packet, and track it until acknowledged by PUBACK.
    /// Returns <see langword="false"/> if all 65,535 PacketId values are currently in-flight.
    /// </summary>
    public bool TryTrackQoS1Publish(
        TopicName topic,
        ReadOnlyMemory<byte> payload,
        [NotNullWhen(true)] out PublishPacket? packet,
        bool retain = false)
    {
        ArgumentNullException.ThrowIfNull(topic);

        DateTime now = _timeProvider.GetUtcNow().UtcDateTime;
        for (int attempt = 0; attempt < ushort.MaxValue; attempt++)
        {
            uint next = (uint)Interlocked.Increment(ref _nextPacketId);
            ushort rawId = (ushort)((next - 1) % ushort.MaxValue + 1);
            PacketId packetId = PacketId.Parse(rawId);
            var candidate = PublishPacket.CreateQoS1(topic, packetId, payload, duplicate: false, retain: retain);
            var entry = new InflightQoS1Message(candidate, now, RetryCount: 0);

            if (_inflightQoS1.TryAdd(rawId, entry))
            {
                packet = candidate;
                return true;
            }
        }

        packet = null;
        return false;
    }

    /// <summary>
    /// Allocates a non-zero PacketId, creates a QoS 1 PUBLISH packet, and tracks it until acknowledged by PUBACK.
    /// </summary>
    public PublishPacket TrackQoS1Publish(TopicName topic, ReadOnlyMemory<byte> payload, bool retain = false)
    {
        if (!TryTrackQoS1Publish(topic, payload, out PublishPacket? packet, retain))
        {
            throw new InvalidOperationException("No available PacketId values for QoS 1 inflight tracking.");
        }

        return packet;
    }

    public bool AcknowledgePubAck(PacketId packetId) =>
        _inflightQoS1.TryRemove(packetId.Value, out _);

    public IReadOnlyList<PublishPacket> CollectDueQoS1Retries(
        DateTime utcNow,
        TimeSpan retryInterval,
        int maxRetries)
    {
        if (retryInterval <= TimeSpan.Zero || _inflightQoS1.IsEmpty)
        {
            return [];
        }

        List<PublishPacket>? due = null;

        foreach ((ushort key, InflightQoS1Message entry) in _inflightQoS1)
        {
            if (utcNow - entry.SentAtUtc < retryInterval)
            {
                continue;
            }

            if (entry.RetryCount >= maxRetries)
            {
                _inflightQoS1.TryRemove(new KeyValuePair<ushort, InflightQoS1Message>(key, entry));
                continue;
            }

            var updated = entry with
            {
                SentAtUtc = utcNow,
                RetryCount = entry.RetryCount + 1
            };

            if (_inflightQoS1.TryUpdate(key, updated, entry))
            {
                due ??= [];
                due.Add(PublishPacket.CreateQoS1(
                    entry.Packet.Topic,
                    entry.Packet.PacketId!.Value,
                    entry.Packet.Payload,
                    duplicate: true,
                    retain: entry.Packet.Retain));
            }
        }

        return due ?? (IReadOnlyList<PublishPacket>)[];
    }

    /// <summary>
    /// Returns all unacknowledged QoS 1 packets with <c>DUP = 1</c> for redelivery upon reconnect
    /// ([MQTT-4.4.0-1]) and resets their retry timers.
    /// </summary>
    public IReadOnlyList<PublishPacket> GetInflightPacketsForReconnect()
    {
        if (_inflightQoS1.IsEmpty)
        {
            return [];
        }

        DateTime now = _timeProvider.GetUtcNow().UtcDateTime;
        var packets = new List<(ushort Key, PublishPacket Packet)>();

        foreach ((ushort key, InflightQoS1Message entry) in _inflightQoS1)
        {
            var reset = entry with
            {
                SentAtUtc = now,
                RetryCount = 0
            };

            if (_inflightQoS1.TryUpdate(key, reset, entry))
            {
                packets.Add((key, PublishPacket.CreateQoS1(
                    entry.Packet.Topic,
                    entry.Packet.PacketId!.Value,
                    entry.Packet.Payload,
                    duplicate: true,
                    retain: entry.Packet.Retain)));
            }
        }

        packets.Sort(static (a, b) => a.Key.CompareTo(b.Key));
        var result = new PublishPacket[packets.Count];
        for (int i = 0; i < packets.Count; i++)
        {
            result[i] = packets[i].Packet;
        }

        return result;
    }

    /// <summary>
    /// Enqueues a QoS 1 message for an offline <c>CleanSession = 0</c> client, evicting the oldest
    /// queued messages if <paramref name="maxMessages"/> or <paramref name="maxBytes"/> would be exceeded.
    /// </summary>
    public bool TryEnqueueOfflineQoS1(
        TopicName topic,
        ReadOnlyMemory<byte> payload,
        int maxMessages,
        int maxBytes)
    {
        ArgumentNullException.ThrowIfNull(topic);

        if (maxBytes > 0 && payload.Length > maxBytes)
        {
            return false;
        }

        lock (_offlineLock)
        {
            while ((maxMessages > 0 && _offlineQueue.Count >= maxMessages) ||
                   (maxBytes > 0 && _offlineQueuedBytes + payload.Length > maxBytes))
            {
                OfflineQueuedMessage evicted = _offlineQueue.Dequeue();
                _offlineQueuedBytes -= evicted.Payload.Length;
            }

            _offlineQueue.Enqueue(new OfflineQueuedMessage(topic, payload));
            _offlineQueuedBytes += payload.Length;
            return true;
        }
    }

    /// <summary>
    /// Drains offline-queued QoS 1 messages in FIFO order, allocating PacketIds and moving them
    /// into in-flight tracking (<c>DUP = 0</c>). Stops without losing remaining queued messages
    /// if all 65,535 PacketIds are currently in-flight.
    /// </summary>
    public IReadOnlyList<PublishPacket> DrainOfflineQoS1ToInflight()
    {
        lock (_offlineLock)
        {
            if (_offlineQueue.Count == 0)
            {
                return [];
            }

            var result = new List<PublishPacket>(_offlineQueue.Count);
            while (_offlineQueue.Count > 0)
            {
                OfflineQueuedMessage next = _offlineQueue.Peek();
                if (!TryTrackQoS1Publish(next.Topic, next.Payload, out PublishPacket? packet))
                {
                    break;
                }

                _offlineQueue.Dequeue();
                _offlineQueuedBytes -= next.Payload.Length;
                result.Add(packet);
            }

            return result;
        }
    }
}
