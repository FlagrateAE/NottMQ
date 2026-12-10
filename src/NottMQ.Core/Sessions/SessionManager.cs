using System.Collections.Concurrent;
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

    public sealed record Accepted(ClientSession Session) : SessionRegistrationResult;

    public sealed record Rejected(ConnectReturnCode ReturnCode) : SessionRegistrationResult;
}

/// <summary>
/// Thread-safe registry of active MQTT client sessions, handling ClientId validation and session takeover.
/// </summary>
public sealed class SessionManager
{
    private readonly ConcurrentDictionary<string, ClientSession> _sessions = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;

    public SessionManager(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public int ActiveSessionCount => _sessions.Count;

    public bool TryGetSession(string clientId, [NotNullWhen(true)] out ClientSession? session) =>
        _sessions.TryGetValue(clientId, out session);

    public async ValueTask<SessionRegistrationResult> TryRegisterSessionAsync(
        ConnectPacket connect,
        IClientConnection connection,
        CancellationToken cancellationToken = default,
        Func<string, CancellationToken, ValueTask>? closeHandler = null)
    {
        ArgumentNullException.ThrowIfNull(connect);
        ArgumentNullException.ThrowIfNull(connection);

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

        var newSession = new ClientSession(
            clientId,
            connect.CleanSession,
            connect.KeepAliveSeconds,
            connection,
            timeProvider: _timeProvider,
            closeHandler: closeHandler);

        while (true)
        {
            if (_sessions.TryGetValue(clientId, out ClientSession? existingSession))
            {
                // [MQTT-3.1.4-2] Disconnect existing client before registering the new session.
                if (_sessions.TryRemove(new KeyValuePair<string, ClientSession>(clientId, existingSession)))
                {
                    await existingSession.CloseAsync("Session takeover", cancellationToken)
                        .ConfigureAwait(false);
                }

                continue;
            }

            if (_sessions.TryAdd(clientId, newSession))
            {
                return new SessionRegistrationResult.Accepted(newSession);
            }
        }
    }

    public bool RemoveSession(string clientId, ClientSession expectedSession)
    {
        ArgumentException.ThrowIfNullOrEmpty(clientId);
        ArgumentNullException.ThrowIfNull(expectedSession);

        return _sessions.TryRemove(new KeyValuePair<string, ClientSession>(clientId, expectedSession));
    }
}
