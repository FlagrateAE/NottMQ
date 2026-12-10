namespace NottMQ.Core.Sessions;

/// <summary>
/// Identifies a specific accepted MQTT connection session, distinguishing reconnections
/// and takeovers that share the same <see cref="ClientId"/>.
/// </summary>
public readonly record struct SessionId(string ClientId, Guid InstanceId)
{
    public static SessionId New(string clientId)
    {
        ArgumentException.ThrowIfNullOrEmpty(clientId);
        return new SessionId(clientId, Guid.NewGuid());
    }

    public override string ToString() => $"{ClientId} ({InstanceId:N})";
}
