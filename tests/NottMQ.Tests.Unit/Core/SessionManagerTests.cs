using FluentAssertions;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Core;

public class SessionManagerTests
{
    [Fact]
    public async Task TryRegisterSession_EmptyClientId_CleanSessionTrue_GeneratesUniqueClientId()
    {
        var manager = new SessionManager();
        var conn1 = new FakeClientConnection("c1");
        var conn2 = new FakeClientConnection("c2");

        var result1 = await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = string.Empty, CleanSession = true },
            conn1);
        var result2 = await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = string.Empty, CleanSession = true },
            conn2);

        var accepted1 = result1.Should().BeOfType<SessionRegistrationResult.Accepted>().Which;
        accepted1.Session.ClientId.Should().NotBeNullOrWhiteSpace();

        var accepted2 = result2.Should().BeOfType<SessionRegistrationResult.Accepted>().Which;
        accepted2.Session.ClientId.Should().NotBe(accepted1.Session.ClientId);
        manager.ActiveSessionCount.Should().Be(2);
    }

    [Fact]
    public async Task TryRegisterSession_EmptyClientId_CleanSessionFalse_ReturnsIdentifierRejected()
    {
        var manager = new SessionManager();
        var conn = new FakeClientConnection("c1");

        var result = await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = string.Empty, CleanSession = false },
            conn);

        var rejected = result.Should().BeOfType<SessionRegistrationResult.Rejected>().Which;
        rejected.ReturnCode.Should().Be(ConnectReturnCode.IdentifierRejected);
        manager.ActiveSessionCount.Should().Be(0);
    }

    [Fact]
    public async Task TryRegisterSession_DuplicateClientId_PerformsTakeoverAndGuardsRemoveSession()
    {
        var manager = new SessionManager();
        var oldConn = new FakeClientConnection("old");
        var newConn = new FakeClientConnection("new");

        var first = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "device-1", CleanSession = true },
            oldConn)).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        var second = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "device-1", CleanSession = true },
            newConn)).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        oldConn.IsClosed.Should().BeTrue();
        oldConn.CloseReason.Should().Be("Session takeover");

        newConn.IsClosed.Should().BeFalse();
        manager.ActiveSessionCount.Should().Be(1);
        manager.TryGetSession("device-1", out ClientSession? current).Should().BeTrue();
        current.Should().BeSameAs(second.Session);

        // Removing the stale session reference must not remove the new active session.
        manager.RemoveSession("device-1", first.Session).Should().BeFalse();
        manager.ActiveSessionCount.Should().Be(1);

        // Removing the current session reference succeeds.
        manager.RemoveSession("device-1", second.Session).Should().BeTrue();
        manager.ActiveSessionCount.Should().Be(0);
    }

    [Fact]
    public void ClientSession_HasKeepAliveExpired_RespectsZeroAndMultiplier()
    {
        var conn = new FakeClientConnection();
        var start = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

        var zeroKeepAlive = new ClientSession("c0", true, 0, conn, start);
        zeroKeepAlive.HasKeepAliveExpired(start.AddHours(10), 1.5).Should().BeFalse();

        var session = new ClientSession("c1", true, 10, conn, start);
        session.HasKeepAliveExpired(start.AddSeconds(15), 1.5).Should().BeFalse();
        session.HasKeepAliveExpired(start.AddSeconds(15.1), 1.5).Should().BeTrue();
    }

    [Fact]
    public async Task TryRegisterSession_CleanSessionFalse_DisconnectThenReconnect_ResumesSessionWithSessionPresent()
    {
        var manager = new SessionManager();

        var first = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "persist-1", CleanSession = false },
            new FakeClientConnection("c1"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        first.SessionPresent.Should().BeFalse();
        first.EvictedSessionId.Should().BeNull();

        manager.DetachOrRemoveSession(first.Session).Should().BeTrue();
        manager.ActiveSessionCount.Should().Be(0);
        manager.StoredSessionCount.Should().Be(1);
        manager.TryGetSessionOrOfflineState(first.Session.Id, out ClientSession? onlineBefore, out PersistentSessionState? offlineBefore)
            .Should().BeTrue();
        onlineBefore.Should().BeNull();
        offlineBefore.Should().BeSameAs(first.Session.State);

        var resumed = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "persist-1", CleanSession = false },
            new FakeClientConnection("c2"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        resumed.SessionPresent.Should().BeTrue();
        resumed.EvictedSessionId.Should().BeNull();
        resumed.Session.Id.Should().Be(first.Session.Id);
        resumed.Session.State.Should().BeSameAs(first.Session.State);
        manager.ActiveSessionCount.Should().Be(1);
        manager.StoredSessionCount.Should().Be(0);
    }

    [Fact]
    public async Task TryRegisterSession_CleanSessionTrue_AfterOfflineCleanSessionFalse_EvictsStoredState()
    {
        var manager = new SessionManager();

        var first = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "persist-2", CleanSession = false },
            new FakeClientConnection("c1"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;
        manager.DetachOrRemoveSession(first.Session).Should().BeTrue();

        var clean = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "persist-2", CleanSession = true },
            new FakeClientConnection("c2"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        clean.SessionPresent.Should().BeFalse();
        clean.EvictedSessionId.Should().Be(first.Session.Id);
        clean.Session.Id.Should().NotBe(first.Session.Id);
        manager.StoredSessionCount.Should().Be(0);
        manager.ActiveSessionCount.Should().Be(1);
    }

    [Fact]
    public async Task TryRegisterSession_OnlineTakeover_CleanSessionFalseByCleanSessionFalse_PreservesStateAndSessionPresent()
    {
        var manager = new SessionManager();
        var oldConn = new FakeClientConnection("old");
        var newConn = new FakeClientConnection("new");

        var first = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "takeover-persist", CleanSession = false },
            oldConn)).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        var second = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "takeover-persist", CleanSession = false },
            newConn)).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        oldConn.IsClosed.Should().BeTrue();
        second.SessionPresent.Should().BeTrue();
        second.EvictedSessionId.Should().BeNull();
        second.Session.Id.Should().Be(first.Session.Id);

        // Late detach from the overtaken connection must not detach the new active connection.
        manager.DetachOrRemoveSession(first.Session).Should().BeFalse();
        manager.ActiveSessionCount.Should().Be(1);
        manager.StoredSessionCount.Should().Be(0);
    }

    [Fact]
    public async Task TryRegisterSession_OnlineTakeover_CleanSessionFalseByCleanSessionTrue_EvictsStoredState()
    {
        var manager = new SessionManager();
        var oldConn = new FakeClientConnection("old");

        var first = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "takeover-clean", CleanSession = false },
            oldConn)).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        var second = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "takeover-clean", CleanSession = true },
            new FakeClientConnection("new"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        oldConn.IsClosed.Should().BeTrue();
        second.SessionPresent.Should().BeFalse();
        second.EvictedSessionId.Should().Be(first.Session.Id);
        second.Session.Id.Should().NotBe(first.Session.Id);
        manager.StoredSessionCount.Should().Be(0);
    }

    [Fact]
    public async Task TryRegisterSession_CleanSessionFalse_ExpiredOfflineSession_IsEvicted()
    {
        var clock = new FakeTimeProvider(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
        var manager = new SessionManager(clock, offlineSessionExpiry: TimeSpan.FromSeconds(10));

        var first = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "expiring", CleanSession = false },
            new FakeClientConnection("c1"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;
        manager.DetachOrRemoveSession(first.Session).Should().BeTrue();

        clock.Advance(TimeSpan.FromSeconds(11));

        var next = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "expiring", CleanSession = false },
            new FakeClientConnection("c2"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        next.SessionPresent.Should().BeFalse();
        next.EvictedSessionId.Should().Be(first.Session.Id);
        next.Session.Id.Should().NotBe(first.Session.Id);
    }

    [Fact]
    public async Task TryRegisterSession_WillQoS2_ReturnsNotAuthorized()
    {
        var manager = new SessionManager();
        var will = new MqttWill(TopicName.Parse("status/c1"), "offline"u8.ToArray(), MqttQoS.ExactlyOnce);

        SessionRegistrationResult result = await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "c1", CleanSession = true, Will = will },
            new FakeClientConnection("c1"));

        var rejected = result.Should().BeOfType<SessionRegistrationResult.Rejected>().Which;
        rejected.ReturnCode.Should().Be(ConnectReturnCode.NotAuthorized);
        manager.ActiveSessionCount.Should().Be(0);
    }

    [Fact]
    public async Task TryRegisterSession_AttachesWillToSession_AndDoesNotPersistAcrossReconnect()
    {
        var manager = new SessionManager();
        var will = new MqttWill(TopicName.Parse("status/c1"), "offline"u8.ToArray(), MqttQoS.AtLeastOnce, Retain: true);

        var first = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "c1", CleanSession = false, Will = will },
            new FakeClientConnection("c1"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;
        first.Session.Will.Should().Be(will);
        manager.DetachOrRemoveSession(first.Session).Should().BeTrue();

        var second = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "c1", CleanSession = false },
            new FakeClientConnection("c2"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;
        second.SessionPresent.Should().BeTrue();
        second.Session.Will.Should().BeNull();
    }

    [Fact]
    public async Task TryGetSessionOrOfflineState_ExpiredOfflineSession_ReturnsFalseAndEvictsState()
    {
        var clock = new FakeTimeProvider(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
        var manager = new SessionManager(clock, offlineSessionExpiry: TimeSpan.FromSeconds(10));

        var accepted = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "expiring-sub", CleanSession = false },
            new FakeClientConnection("c1"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;
        manager.DetachOrRemoveSession(accepted.Session).Should().BeTrue();
        manager.StoredSessionCount.Should().Be(1);

        clock.Advance(TimeSpan.FromSeconds(11));

        bool found = manager.TryGetSessionOrOfflineState(
            accepted.Session.Id,
            out ClientSession? online,
            out PersistentSessionState? offline,
            out bool isExpired);

        found.Should().BeFalse();
        isExpired.Should().BeTrue();
        online.Should().BeNull();
        offline.Should().BeNull();
        manager.StoredSessionCount.Should().Be(0);
    }

    [Fact]
    public async Task PurgeExpiredOfflineSessions_RemovesOnlyExpiredSessionsAndReturnsTheirIds()
    {
        var clock = new FakeTimeProvider(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
        var manager = new SessionManager(clock, offlineSessionExpiry: TimeSpan.FromSeconds(10));

        var oldSession = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "old-client", CleanSession = false },
            new FakeClientConnection("c1"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;
        manager.DetachOrRemoveSession(oldSession.Session).Should().BeTrue();

        clock.Advance(TimeSpan.FromSeconds(6));

        var freshSession = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "fresh-client", CleanSession = false },
            new FakeClientConnection("c2"))).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;
        manager.DetachOrRemoveSession(freshSession.Session).Should().BeTrue();

        clock.Advance(TimeSpan.FromSeconds(5));

        IReadOnlyList<SessionId> purged = manager.PurgeExpiredOfflineSessions();

        purged.Should().Equal(oldSession.Session.Id);
        manager.StoredSessionCount.Should().Be(1);
        manager.TryGetOfflineState("old-client", out _).Should().BeFalse();
        manager.TryGetOfflineState("fresh-client", out _).Should().BeTrue();
    }

    [Fact]
    public async Task TryRegisterSession_ClientIdIsCaseSensitive_KeepsBothSessionsActive()
    {
        var manager = new SessionManager();
        var upperConn = new FakeClientConnection("upper");
        var lowerConn = new FakeClientConnection("lower");

        var upper = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "Abc", CleanSession = true },
            upperConn)).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        var lower = (await manager.TryRegisterSessionAsync(
            new ConnectPacket { ClientId = "abc", CleanSession = true },
            lowerConn)).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

        upperConn.IsClosed.Should().BeFalse();
        lowerConn.IsClosed.Should().BeFalse();
        manager.ActiveSessionCount.Should().Be(2);
        manager.TryGetSession("Abc", out ClientSession? foundUpper).Should().BeTrue();
        manager.TryGetSession("abc", out ClientSession? foundLower).Should().BeTrue();
        foundUpper.Should().BeSameAs(upper.Session);
        foundLower.Should().BeSameAs(lower.Session);
    }

    [Fact]
    public async Task TryRegisterSession_BulkEmptyClientIds_GenerateUniqueIdsWithoutCollisions()
    {
        const int count = 500;
        var manager = new SessionManager();
        var generatedIds = new HashSet<string>(StringComparer.Ordinal);

        for (int i = 0; i < count; i++)
        {
            var conn = new FakeClientConnection($"anon-{i}");
            var accepted = (await manager.TryRegisterSessionAsync(
                new ConnectPacket { ClientId = "", CleanSession = true },
                conn)).Should().BeOfType<SessionRegistrationResult.Accepted>().Which;

            generatedIds.Add(accepted.Session.ClientId).Should().BeTrue("every generated ClientId must be unique");
            conn.IsClosed.Should().BeFalse();
        }

        manager.ActiveSessionCount.Should().Be(count);
    }
}
