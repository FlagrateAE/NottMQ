using System.Diagnostics.CodeAnalysis;
using NottMQ.Core.Abstractions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Sessions;

/// <summary>
/// Represents an active MQTT client connection bound to a <see cref="PersistentSessionState"/>.
/// </summary>
public sealed class ClientSession
{
    private readonly TimeProvider _timeProvider;
    private readonly Func<string, CancellationToken, ValueTask>? _closeHandler;
    private long _lastActivityTicks;
    private int _isCleanDisconnect;
    private MqttWill? _will;

    public ClientSession(
        string clientId,
        bool cleanSession,
        ushort keepAliveSeconds,
        IClientConnection connection,
        DateTime? connectedAtUtc = null,
        TimeProvider? timeProvider = null,
        Func<string, CancellationToken, ValueTask>? closeHandler = null,
        PersistentSessionState? state = null,
        MqttWill? will = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(clientId);
        ArgumentNullException.ThrowIfNull(connection);

        _timeProvider = timeProvider ?? TimeProvider.System;
        _closeHandler = closeHandler;

        DateTime now = connectedAtUtc ?? _timeProvider.GetUtcNow().UtcDateTime;
        if (state is not null)
        {
            if (!string.Equals(state.ClientId, clientId, StringComparison.Ordinal))
            {
                throw new ArgumentException("Persistent session state belongs to a different ClientId.", nameof(state));
            }

            state.MarkReconnected();
            State = state;
        }
        else
        {
            State = new PersistentSessionState(clientId, cleanSession, _timeProvider, now);
        }

        ClientId = clientId;
        CleanSession = cleanSession;
        KeepAliveSeconds = keepAliveSeconds;
        Connection = connection;
        ConnectedAtUtc = now;
        _lastActivityTicks = now.Ticks;
        _will = will;
    }

    public PersistentSessionState State { get; }
    public SessionId Id => State.Id;
    public Guid ConnectionInstanceId { get; } = Guid.NewGuid();
    public string ClientId { get; }
    public bool CleanSession { get; }
    public ushort KeepAliveSeconds { get; }
    public DateTime ConnectedAtUtc { get; }
    public DateTime LastActivityUtc => new(Volatile.Read(ref _lastActivityTicks), DateTimeKind.Utc);
    public bool IsCleanDisconnect => Volatile.Read(ref _isCleanDisconnect) == 1;
    public MqttWill? Will => Volatile.Read(ref _will);
    public IClientConnection Connection { get; }
    public int InflightQoS1Count => State.InflightQoS1Count;

    public void Touch()
    {
        Volatile.Write(ref _lastActivityTicks, _timeProvider.GetUtcNow().UtcDateTime.Ticks);
    }

    public void MarkCleanDisconnect()
    {
        Volatile.Write(ref _isCleanDisconnect, 1);
        Volatile.Write(ref _will, null);
    }

    /// <summary>
    /// Atomically retrieves and clears the session's Will message so it can be published at most once.
    /// </summary>
    public MqttWill? ConsumeWill() => Interlocked.Exchange(ref _will, null);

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
    /// Attempts to allocate a non-zero PacketId, create a QoS 1 PUBLISH packet, and track it until acknowledged by PUBACK.
    /// </summary>
    public bool TryTrackQoS1Publish(
        TopicName topic,
        ReadOnlyMemory<byte> payload,
        [NotNullWhen(true)] out PublishPacket? packet,
        bool retain = false) =>
        State.TryTrackQoS1Publish(topic, payload, out packet, retain);

    /// <summary>
    /// Allocates a non-zero PacketId, creates a QoS 1 PUBLISH packet, and tracks it until acknowledged by PUBACK.
    /// </summary>
    public PublishPacket TrackQoS1Publish(TopicName topic, ReadOnlyMemory<byte> payload, bool retain = false) =>
        State.TrackQoS1Publish(topic, payload, retain);

    public bool AcknowledgePubAck(PacketId packetId) =>
        State.AcknowledgePubAck(packetId);

    public IReadOnlyList<PublishPacket> CollectDueQoS1Retries(
        DateTime utcNow,
        TimeSpan retryInterval,
        int maxRetries) =>
        State.CollectDueQoS1Retries(utcNow, retryInterval, maxRetries);
}
