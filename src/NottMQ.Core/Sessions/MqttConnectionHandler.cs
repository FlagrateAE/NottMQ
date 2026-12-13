using NottMQ.Core.Abstractions;
using NottMQ.Core.Configuration;
using NottMQ.Core.Routing;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Sessions;

/// <summary>
/// Handles the MQTT v3.1.1 connection lifecycle and control packets for a single client connection.
/// </summary>
public sealed class MqttConnectionHandler : IDisposable
{
    private enum ConnectionState
    {
        AwaitingConnect,
        Connected,
        Closed
    }

    private readonly IClientConnection _connection;
    private readonly SessionManager _sessionManager;
    private readonly TopicTrie _topicTrie;
    private readonly BrokerOptions _options;
    private readonly RetainedMessageStore _retainedStore;
    private readonly bool _ownsTopicTrie;
    private readonly bool _ownsRetainedStore;
    private int _state = (int)ConnectionState.AwaitingConnect;
    private int _disposed;

    public MqttConnectionHandler(
        IClientConnection connection,
        SessionManager sessionManager,
        TopicTrie? topicTrie = null,
        BrokerOptions? options = null,
        RetainedMessageStore? retainedStore = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(sessionManager);

        _connection = connection;
        _sessionManager = sessionManager;
        _ownsTopicTrie = topicTrie is null;
        _topicTrie = topicTrie ?? new TopicTrie();
        _options = options ?? new BrokerOptions();
        _ownsRetainedStore = retainedStore is null;
        _retainedStore = retainedStore ?? new RetainedMessageStore(_options);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        if (_ownsTopicTrie)
        {
            _topicTrie.Dispose();
        }

        if (_ownsRetainedStore)
        {
            _retainedStore.Dispose();
        }
    }

    public ClientSession? Session { get; private set; }
    public bool IsClosed => Volatile.Read(ref _state) == (int)ConnectionState.Closed;

    public ValueTask CloseAsync(string reason, CancellationToken cancellationToken = default)
    {
        Volatile.Write(ref _state, (int)ConnectionState.Closed);
        return _connection.CloseAsync(reason, cancellationToken);
    }

    public async ValueTask HandlePacketAsync(MqttPacket packet, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);

        switch ((ConnectionState)Volatile.Read(ref _state))
        {
            case ConnectionState.AwaitingConnect:
                await HandleConnectHandshakeAsync(packet, cancellationToken).ConfigureAwait(false);
                return;

            case ConnectionState.Closed:
                return;

            case ConnectionState.Connected:
                break;
        }

        Session!.Touch();

        switch (packet)
        {
            case ConnectPacket:
                // [MQTT-3.1.0-2] A Client can only send the CONNECT Packet once over a Network Connection.
                await CloseAsync("Duplicate CONNECT packet", cancellationToken).ConfigureAwait(false);
                break;

            case PingReqPacket:
                // [MQTT-3.12.4-1]
                await _connection.SendAsync(PingRespPacket.Instance, cancellationToken).ConfigureAwait(false);
                break;

            case DisconnectPacket:
                // [MQTT-3.14.4-1]
                Session.MarkCleanDisconnect();
                await CloseAsync("Client disconnected", cancellationToken).ConfigureAwait(false);
                break;

            case SubscribePacket subscribe:
                await HandleSubscribeAsync(Session, subscribe, cancellationToken).ConfigureAwait(false);
                break;

            case UnsubscribePacket unsubscribe:
                await HandleUnsubscribeAsync(Session, unsubscribe, cancellationToken).ConfigureAwait(false);
                break;

            case PublishPacket publish:
                await HandlePublishAsync(publish, cancellationToken).ConfigureAwait(false);
                break;

            case PubAckPacket pubAck:
                Session.AcknowledgePubAck(pubAck.PacketId);
                break;

            default:
                // [MQTT-4.8.0-1] Server-only or unexpected packet types are a protocol violation.
                await CloseAsync($"Invalid packet type for client: {packet.PacketType}", cancellationToken)
                    .ConfigureAwait(false);
                break;
        }
    }

    public async ValueTask OnDisconnectedAsync()
    {
        Volatile.Write(ref _state, (int)ConnectionState.Closed);
        ClientSession? session = Session;
        if (session is not null)
        {
            Session = null;
            _sessionManager.DetachOrRemoveSession(session);
            if (session.CleanSession)
            {
                _topicTrie.UnsubscribeAll(session.Id);
            }

            if (!session.IsCleanDisconnect && session.ConsumeWill() is { } will)
            {
                await PublishToSubscribersAsync(will.Topic, will.Message, will.QoS, will.Retain)
                    .ConfigureAwait(false);
            }
        }
    }

    private async ValueTask HandleConnectHandshakeAsync(MqttPacket packet, CancellationToken cancellationToken)
    {
        if (packet is not ConnectPacket connect)
        {
            // [MQTT-3.1.0-1] First packet MUST be CONNECT; close without CONNACK.
            await CloseAsync("First packet must be CONNECT", cancellationToken).ConfigureAwait(false);
            return;
        }

        if (!string.Equals(connect.ProtocolName, MqttProtocolConstants.ProtocolName, StringComparison.Ordinal) ||
            connect.ProtocolLevel != MqttProtocolConstants.ProtocolLevel)
        {
            // [MQTT-3.1.2-2]
            Volatile.Write(ref _state, (int)ConnectionState.Closed);
            await _connection.SendAsync(
                new ConnAckPacket
                {
                    SessionPresent = false,
                    ReturnCode = ConnectReturnCode.UnacceptableProtocolVersion
                },
                cancellationToken).ConfigureAwait(false);

            await CloseAsync("Unacceptable protocol version", cancellationToken).ConfigureAwait(false);
            return;
        }

        SessionRegistrationResult registration = await _sessionManager
            .TryRegisterSessionAsync(connect, _connection, cancellationToken, CloseAsync, HandleSessionTakeoverAsync)
            .ConfigureAwait(false);

        switch (registration)
        {
            case SessionRegistrationResult.Rejected rejected:
                Volatile.Write(ref _state, (int)ConnectionState.Closed);
                await _connection.SendAsync(
                    new ConnAckPacket
                    {
                        SessionPresent = false,
                        ReturnCode = rejected.ReturnCode
                    },
                    cancellationToken).ConfigureAwait(false);

                await CloseAsync($"Connection rejected: {rejected.ReturnCode}", cancellationToken)
                    .ConfigureAwait(false);
                return;

            case SessionRegistrationResult.Accepted accepted:
                if (accepted.EvictedSessionId.HasValue)
                {
                    _topicTrie.UnsubscribeAll(accepted.EvictedSessionId.Value);
                }

                if (Interlocked.CompareExchange(
                        ref _state,
                        (int)ConnectionState.Connected,
                        (int)ConnectionState.AwaitingConnect) != (int)ConnectionState.AwaitingConnect)
                {
                    _sessionManager.DetachOrRemoveSession(accepted.Session);
                    return;
                }

                Session = accepted.Session;

                await _connection.SendAsync(
                    new ConnAckPacket
                    {
                        SessionPresent = accepted.SessionPresent,
                        ReturnCode = ConnectReturnCode.Accepted
                    },
                    cancellationToken).ConfigureAwait(false);

                if (accepted.SessionPresent)
                {
                    foreach (PublishPacket inflight in accepted.Session.State.GetInflightPacketsForReconnect())
                    {
                        await _connection.SendAsync(inflight, cancellationToken).ConfigureAwait(false);
                    }

                    foreach (PublishPacket queued in accepted.Session.State.DrainOfflineQoS1ToInflight())
                    {
                        await _connection.SendAsync(queued, cancellationToken).ConfigureAwait(false);
                    }
                }
                return;
        }
    }

    private async ValueTask HandleSubscribeAsync(
        ClientSession session,
        SubscribePacket subscribe,
        CancellationToken cancellationToken)
    {
        var returnCodes = new SubscribeReturnCode[subscribe.Subscriptions.Count];
        for (int i = 0; i < subscribe.Subscriptions.Count; i++)
        {
            TopicSubscription subscription = subscribe.Subscriptions[i];

            bool exceedsDepth = _options.MaxTopicFilterLevels > 0 &&
                                subscription.TopicFilter.Levels.Count > _options.MaxTopicFilterLevels;
            bool exceedsClientLimit = _options.MaxSubscriptionsPerClient > 0 &&
                                      !_topicTrie.HasSubscription(session.Id, subscription.TopicFilter) &&
                                      _topicTrie.GetSubscriptionCount(session.Id) >= _options.MaxSubscriptionsPerClient;

            if (exceedsDepth || exceedsClientLimit)
            {
                // [MQTT-3.8.4-5] Reject oversized or over-quota filters with 0x80 Failure.
                returnCodes[i] = SubscribeReturnCode.Failure;
                continue;
            }

            // [MQTT-3.8.4-6] Grant at most QoS 1 (AtLeastOnce) until QoS 2 is supported.
            MqttQoS grantedQoS = subscription.RequestedQoS == MqttQoS.AtMostOnce
                ? MqttQoS.AtMostOnce
                : MqttQoS.AtLeastOnce;

            _topicTrie.Subscribe(session.Id, subscription.TopicFilter, grantedQoS);
            returnCodes[i] = grantedQoS == MqttQoS.AtMostOnce
                ? SubscribeReturnCode.SuccessQoS0
                : SubscribeReturnCode.SuccessQoS1;
        }

        await _connection.SendAsync(
            new SubAckPacket
            {
                PacketId = subscribe.PacketId,
                ReturnCodes = returnCodes
            },
            cancellationToken).ConfigureAwait(false);

        for (int i = 0; i < subscribe.Subscriptions.Count; i++)
        {
            if (returnCodes[i] == SubscribeReturnCode.Failure)
            {
                continue;
            }

            MqttQoS grantedQoS = returnCodes[i] == SubscribeReturnCode.SuccessQoS0
                ? MqttQoS.AtMostOnce
                : MqttQoS.AtLeastOnce;

            IReadOnlyList<RetainedMessage> retainedMatches = _retainedStore.Match(subscribe.Subscriptions[i].TopicFilter);
            foreach (RetainedMessage retained in retainedMatches)
            {
                // [MQTT-3.3.1-6], [MQTT-3.3.1-8], [MQTT-3.8.4-3] Retained delivery after SUBACK with RETAIN = 1.
                var effectiveQoS = (MqttQoS)Math.Min((byte)retained.QualityOfService, (byte)grantedQoS);
                if (effectiveQoS == MqttQoS.AtLeastOnce)
                {
                    if (!session.TryTrackQoS1Publish(retained.Topic, retained.Payload, out PublishPacket? qos1Retained, retain: true))
                    {
                        await CloseAsync("QoS 1 PacketId space exhausted", cancellationToken).ConfigureAwait(false);
                        return;
                    }

                    await _connection.SendAsync(qos1Retained, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    PublishPacket qos0Retained = PublishPacket.CreateQoS0(retained.Topic, retained.Payload, retain: true);
                    await _connection.SendAsync(qos0Retained, cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    private async ValueTask HandleUnsubscribeAsync(
        ClientSession session,
        UnsubscribePacket unsubscribe,
        CancellationToken cancellationToken)
    {
        foreach (TopicFilter filter in unsubscribe.Filters)
        {
            _topicTrie.Unsubscribe(session.Id, filter);
        }

        await _connection.SendAsync(
            new UnsubAckPacket { PacketId = unsubscribe.PacketId },
            cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask HandlePublishAsync(
        PublishPacket publish,
        CancellationToken cancellationToken)
    {
        if (publish.QualityOfService == MqttQoS.ExactlyOnce)
        {
            await CloseAsync("QoS 2 PUBLISH is not supported", cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        await PublishToSubscribersAsync(
            publish.Topic,
            publish.Payload,
            publish.QualityOfService,
            publish.Retain).ConfigureAwait(false);

        if (publish.QualityOfService == MqttQoS.AtLeastOnce)
        {
            // [MQTT-3.4.1-1] Acknowledge QoS 1 PUBLISH to the sender even if there are no subscribers.
            await _connection.SendAsync(
                new PubAckPacket { PacketId = publish.PacketId!.Value },
                cancellationToken).ConfigureAwait(false);
        }
    }

    private async ValueTask HandleSessionTakeoverAsync(ClientSession evictedSession, MqttWill? will)
    {
        if (evictedSession.CleanSession)
        {
            _topicTrie.UnsubscribeAll(evictedSession.Id);
        }

        if (will is not null)
        {
            await PublishToSubscribersAsync(
                will.Topic,
                will.Message,
                will.QoS,
                will.Retain,
                excludeSessionId: evictedSession.Id).ConfigureAwait(false);
        }
    }

    private async ValueTask PublishToSubscribersAsync(
        TopicName topic,
        ReadOnlyMemory<byte> payload,
        MqttQoS qualityOfService,
        bool retain,
        SessionId? excludeSessionId = null)
    {
        if (retain)
        {
            if (payload.Length == 0)
            {
                _retainedStore.Clear(topic);
            }
            else
            {
                _retainedStore.Set(topic, payload, qualityOfService);
            }
        }

        IReadOnlyList<TopicMatch> matches = _topicTrie.Match(topic);
        if (matches.Count > 0)
        {
            PublishPacket? qos0Outbound = null;

            foreach (TopicMatch match in matches)
            {
                if (excludeSessionId.HasValue && match.SessionId == excludeSessionId.Value)
                {
                    continue;
                }
                if (!_sessionManager.TryGetSessionOrOfflineState(
                        match.SessionId,
                        out ClientSession? targetSession,
                        out PersistentSessionState? offlineState,
                        out bool isExpired))
                {
                    if (isExpired)
                    {
                        _topicTrie.UnsubscribeAll(match.SessionId);
                    }

                    continue;
                }

                try
                {
                    // Effective QoS is the minimum of the incoming PUBLISH QoS and the subscriber's granted QoS.
                    var effectiveQoS = (MqttQoS)Math.Min((byte)qualityOfService, (byte)match.GrantedQoS);
                    if (targetSession is not null)
                    {
                        if (effectiveQoS == MqttQoS.AtLeastOnce)
                        {
                            if (targetSession.TryTrackQoS1Publish(topic, payload, out PublishPacket? qos1Outbound))
                            {
                                await targetSession.Connection.SendAsync(qos1Outbound, CancellationToken.None).ConfigureAwait(false);
                            }
                        }
                        else
                        {
                            // [MQTT-3.3.1-9] Forwarded PUBLISH to existing subscribers always has RETAIN = 0.
                            qos0Outbound ??= PublishPacket.CreateQoS0(topic, payload, retain: false);
                            await targetSession.Connection.SendAsync(qos0Outbound, CancellationToken.None).ConfigureAwait(false);
                        }
                    }
                    else if (offlineState is not null && effectiveQoS == MqttQoS.AtLeastOnce)
                    {
                        offlineState.TryEnqueueOfflineQoS1(
                            topic,
                            payload,
                            _options.MaxOfflineQueueMessages,
                            _options.MaxOfflineQueueBytes);
                    }
                }
                catch (Exception)
                {
                    // Isolate per-subscriber delivery failures so remaining subscribers and the publisher continue.
                }
            }
        }
    }

    public async ValueTask ResendDueQoS1Async(
        DateTime utcNow,
        TimeSpan retryInterval,
        int maxRetries,
        CancellationToken cancellationToken = default)
    {
        ClientSession? session = Session;
        if (Volatile.Read(ref _state) != (int)ConnectionState.Connected || session is null)
        {
            return;
        }

        IReadOnlyList<PublishPacket> due = session.CollectDueQoS1Retries(utcNow, retryInterval, maxRetries);
        foreach (PublishPacket packet in due)
        {
            await _connection.SendAsync(packet, cancellationToken).ConfigureAwait(false);
        }
    }
}
