using System.Collections.Concurrent;
using NottMQ.Core.Abstractions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Sessions;

/// <summary>
/// Represents an active MQTT client session and its connection lifecycle state.
/// </summary>
public sealed class ClientSession
{
    private readonly record struct InflightQoS1Message(
        PublishPacket Packet,
        DateTime SentAtUtc,
        int RetryCount);

    private readonly TimeProvider _timeProvider;
    private readonly Func<string, CancellationToken, ValueTask>? _closeHandler;
    private readonly ConcurrentDictionary<ushort, InflightQoS1Message> _inflightQoS1 = new();
    private long _lastActivityTicks;
    private int _isCleanDisconnect;
    private int _nextPacketId;

    public ClientSession(
        string clientId,
        bool cleanSession,
        ushort keepAliveSeconds,
        IClientConnection connection,
        DateTime? connectedAtUtc = null,
        TimeProvider? timeProvider = null,
        Func<string, CancellationToken, ValueTask>? closeHandler = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(clientId);
        ArgumentNullException.ThrowIfNull(connection);

        _timeProvider = timeProvider ?? TimeProvider.System;
        _closeHandler = closeHandler;
        Id = SessionId.New(clientId);
        ClientId = clientId;
        CleanSession = cleanSession;
        KeepAliveSeconds = keepAliveSeconds;
        Connection = connection;

        DateTime now = connectedAtUtc ?? _timeProvider.GetUtcNow().UtcDateTime;
        ConnectedAtUtc = now;
        _lastActivityTicks = now.Ticks;
    }

    public SessionId Id { get; }
    public string ClientId { get; }
    public bool CleanSession { get; }
    public ushort KeepAliveSeconds { get; }
    public DateTime ConnectedAtUtc { get; }
    public DateTime LastActivityUtc => new(Volatile.Read(ref _lastActivityTicks), DateTimeKind.Utc);
    public bool IsCleanDisconnect => Volatile.Read(ref _isCleanDisconnect) == 1;
    public IClientConnection Connection { get; }
    public int InflightQoS1Count => _inflightQoS1.Count;

    public void Touch()
    {
        Volatile.Write(ref _lastActivityTicks, _timeProvider.GetUtcNow().UtcDateTime.Ticks);
    }

    public void MarkCleanDisconnect()
    {
        Volatile.Write(ref _isCleanDisconnect, 1);
    }

    public ValueTask CloseAsync(string reason, CancellationToken cancellationToken = default) =>
        _closeHandler is not null
            ? _closeHandler(reason, cancellationToken)
            : Connection.CloseAsync(reason, cancellationToken);

    public bool HasKeepAliveExpired(DateTime utcNow, double multiplier)
    {
        if (KeepAliveSeconds == 0)
        {
            return false;
        }

        double timeoutSeconds = KeepAliveSeconds * multiplier;
        return (utcNow - LastActivityUtc).TotalSeconds > timeoutSeconds;
    }

    /// <summary>
    /// Allocates a non-zero PacketId, creates a QoS 1 PUBLISH packet, and tracks it until acknowledged by PUBACK.
    /// </summary>
    public PublishPacket TrackQoS1Publish(TopicName topic, ReadOnlyMemory<byte> payload)
    {
        ArgumentNullException.ThrowIfNull(topic);

        DateTime now = _timeProvider.GetUtcNow().UtcDateTime;
        for (int attempt = 0; attempt < ushort.MaxValue; attempt++)
        {
            uint next = (uint)Interlocked.Increment(ref _nextPacketId);
            ushort rawId = (ushort)((next - 1) % ushort.MaxValue + 1);
            PacketId packetId = PacketId.Parse(rawId);
            var packet = PublishPacket.CreateQoS1(topic, packetId, payload, duplicate: false, retain: false);
            var entry = new InflightQoS1Message(packet, now, RetryCount: 0);

            if (_inflightQoS1.TryAdd(rawId, entry))
            {
                return packet;
            }
        }

        throw new InvalidOperationException("No available PacketId values for QoS 1 inflight tracking.");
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
                    retain: false));
            }
        }

        return due ?? (IReadOnlyList<PublishPacket>)[];
    }
}
