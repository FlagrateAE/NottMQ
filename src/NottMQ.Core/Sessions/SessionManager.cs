using System.Diagnostics.CodeAnalysis;
using NottMQ.Core.Abstractions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Sessions;

public abstract record SessionRegistrationResult
{
    private protected SessionRegistrationResult()
    {
    }

    public sealed record Accepted(
        ClientSession Session,
        bool SessionPresent = false,
        SessionId? EvictedSessionId = null) : SessionRegistrationResult;

    public sealed record Rejected(ConnectReturnCode ReturnCode) : SessionRegistrationResult;
}

/// <summary>
/// Thread-safe registry of active and offline persistent MQTT client sessions,
/// handling ClientId validation, session resumption (<c>CleanSession = 0</c>), and session takeover.
/// </summary>
public sealed class SessionManager
{
    private readonly Lock _stateLock = new();
    private readonly Dictionary<string, ClientSession> _onlineSessions = new(StringComparer.Ordinal);
    private readonly Dictionary<string, PersistentSessionState> _offlineSessions = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _offlineSessionExpiry;

    public SessionManager(TimeProvider? timeProvider = null, TimeSpan? offlineSessionExpiry = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _offlineSessionExpiry = offlineSessionExpiry ?? TimeSpan.Zero;
    }

    public int ActiveSessionCount
    {
        get
        {
            lock (_stateLock)
            {
                return _onlineSessions.Count;
            }
        }
    }

    public int StoredSessionCount
    {
        get
        {
            lock (_stateLock)
            {
                return _offlineSessions.Count;
            }
        }
    }

    public bool TryGetSession(string clientId, [NotNullWhen(true)] out ClientSession? session)
    {
        lock (_stateLock)
        {
            return _onlineSessions.TryGetValue(clientId, out session);
        }
    }

    public bool TryGetOfflineState(string clientId, [NotNullWhen(true)] out PersistentSessionState? state)
    {
        lock (_stateLock)
        {
            return _offlineSessions.TryGetValue(clientId, out state);
        }
    }

    public bool TryGetSessionOrOfflineState(
        SessionId sessionId,
        out ClientSession? onlineSession,
        out PersistentSessionState? offlineState) =>
        TryGetSessionOrOfflineState(sessionId, out onlineSession, out offlineState, out _);

    public bool TryGetSessionOrOfflineState(
        SessionId sessionId,
        out ClientSession? onlineSession,
        out PersistentSessionState? offlineState,
        out bool isExpired)
    {
        lock (_stateLock)
        {
            if (_onlineSessions.TryGetValue(sessionId.ClientId, out ClientSession? online) &&
                online.Id == sessionId)
            {
                onlineSession = online;
                offlineState = null;
                isExpired = false;
                return true;
            }

            if (_offlineSessions.TryGetValue(sessionId.ClientId, out PersistentSessionState? offline) &&
                offline.Id == sessionId)
            {
                if (IsExpired(offline))
                {
                    _offlineSessions.Remove(sessionId.ClientId);
                    onlineSession = null;
                    offlineState = null;
                    isExpired = true;
                    return false;
                }

                onlineSession = null;
                offlineState = offline;
                isExpired = false;
                return true;
            }

            onlineSession = null;
            offlineState = null;
            isExpired = false;
            return false;
        }
    }

    /// <summary>
    /// Removes all expired offline persistent sessions and returns their <see cref="SessionId"/>s
    /// so the caller can purge their subscriptions from the topic trie.
    /// </summary>
    public IReadOnlyList<SessionId> PurgeExpiredOfflineSessions()
    {
        if (_offlineSessionExpiry <= TimeSpan.Zero)
        {
            return [];
        }

        List<SessionId>? expired = null;
        lock (_stateLock)
        {
            if (_offlineSessions.Count == 0)
            {
                return [];
            }

            foreach ((_, PersistentSessionState state) in _offlineSessions)
            {
                if (IsExpired(state))
                {
                    expired ??= [];
                    expired.Add(state.Id);
                }
            }

            if (expired is not null)
            {
                foreach (SessionId id in expired)
                {
                    _offlineSessions.Remove(id.ClientId);
                }
            }
        }

        return expired ?? (IReadOnlyList<SessionId>)[];
    }

    public async ValueTask<SessionRegistrationResult> TryRegisterSessionAsync(
        ConnectPacket connect,
        IClientConnection connection,
        CancellationToken cancellationToken = default,
        Func<string, CancellationToken, ValueTask>? closeHandler = null,
        Func<ClientSession, MqttWill?, ValueTask>? onSessionTakeoverAsync = null)
    {
        ArgumentNullException.ThrowIfNull(connect);
        ArgumentNullException.ThrowIfNull(connection);

        if (connect.Will?.QoS == MqttQoS.ExactlyOnce)
        {
            return new SessionRegistrationResult.Rejected(ConnectReturnCode.NotAuthorized);
        }

        string clientId = connect.ClientId;

        if (string.IsNullOrEmpty(clientId))
        {
            if (!connect.CleanSession)
            {
                // [MQTT-3.1.3-8]
                return new SessionRegistrationResult.Rejected(ConnectReturnCode.IdentifierRejected);
            }

            // [MQTT-3.1.3-6], [MQTT-3.1.3-7]
            clientId = $"nottmq-{Guid.NewGuid():N}";
        }

        while (true)
        {
            ClientSession? sessionToClose;
            MqttWill? takeoverWill = null;
            lock (_stateLock)
            {
                if (_onlineSessions.TryGetValue(clientId, out ClientSession? existingOnline))
                {
                    // [MQTT-3.1.4-2] Disconnect existing client before registering the new session.
                    _onlineSessions.Remove(clientId);
                    if (!existingOnline.CleanSession)
                    {
                        existingOnline.State.MarkDisconnected();
                        _offlineSessions[clientId] = existingOnline.State;
                    }

                    // Atomically claim the evicted session's Will before closing it so the Will is published
                    // deterministically before the new session registers and cannot race asynchronously.
                    takeoverWill = onSessionTakeoverAsync is not null && !existingOnline.IsCleanDisconnect
                        ? existingOnline.ConsumeWill()
                        : null;
                    sessionToClose = existingOnline;
                }
                else
                {
                    _offlineSessions.Remove(clientId, out PersistentSessionState? stored);

                    SessionId? evictedSessionId = null;
                    PersistentSessionState state;
                    bool sessionPresent;

                    if (connect.CleanSession)
                    {
                        if (stored is not null)
                        {
                            evictedSessionId = stored.Id;
                        }

                        state = new PersistentSessionState(clientId, cleanSession: true, _timeProvider);
                        sessionPresent = false;
                    }
                    else if (stored is not null && !IsExpired(stored))
                    {
                        state = stored;
                        sessionPresent = true;
                    }
                    else
                    {
                        if (stored is not null)
                        {
                            evictedSessionId = stored.Id;
                        }

                        state = new PersistentSessionState(clientId, cleanSession: false, _timeProvider);
                        sessionPresent = false;
                    }

                    var newSession = new ClientSession(
                        clientId,
                        connect.CleanSession,
                        connect.KeepAliveSeconds,
                        connection,
                        timeProvider: _timeProvider,
                        closeHandler: closeHandler,
                        state: state,
                        will: connect.Will);

                    _onlineSessions[clientId] = newSession;
                    return new SessionRegistrationResult.Accepted(newSession, sessionPresent, evictedSessionId);
                }
            }

            await sessionToClose.CloseAsync("Session takeover", cancellationToken).ConfigureAwait(false);
            if (onSessionTakeoverAsync is not null)
            {
                await onSessionTakeoverAsync(sessionToClose, takeoverWill).ConfigureAwait(false);
            }
        }
    }

    public bool RemoveSession(string clientId, ClientSession expectedSession)
    {
        ArgumentException.ThrowIfNullOrEmpty(clientId);
        ArgumentNullException.ThrowIfNull(expectedSession);

        lock (_stateLock)
        {
            if (_onlineSessions.TryGetValue(clientId, out ClientSession? current) &&
                ReferenceEquals(current, expectedSession))
            {
                _onlineSessions.Remove(clientId);
                return true;
            }

            return false;
        }
    }

    /// <summary>
    /// Detaches an active session if it is still the current connection for its <c>ClientId</c>.
    /// For <c>CleanSession = 0</c>, moves its <see cref="PersistentSessionState"/> to offline storage;
    /// for <c>CleanSession = 1</c>, discards it completely.
    /// </summary>
    public bool DetachOrRemoveSession(ClientSession expectedSession)
    {
        ArgumentNullException.ThrowIfNull(expectedSession);

        lock (_stateLock)
        {
            if (!_onlineSessions.TryGetValue(expectedSession.ClientId, out ClientSession? current) ||
                !ReferenceEquals(current, expectedSession))
            {
                return false;
            }

            _onlineSessions.Remove(expectedSession.ClientId);
            if (!expectedSession.CleanSession)
            {
                expectedSession.State.MarkDisconnected();
                _offlineSessions[expectedSession.ClientId] = expectedSession.State;
            }

            return true;
        }
    }

    private bool IsExpired(PersistentSessionState state)
    {
        if (_offlineSessionExpiry <= TimeSpan.Zero || state.DisconnectedAtUtc is not { } disconnectedAt)
        {
            return false;
        }

        return _timeProvider.GetUtcNow().UtcDateTime - disconnectedAt > _offlineSessionExpiry;
    }
}
