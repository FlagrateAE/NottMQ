using NottMQ.Core.Sessions;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Routing;

/// <summary>
/// Represents a matched subscriber session and the effective QoS granted for a topic.
/// </summary>
public readonly record struct TopicMatch(SessionId SessionId, MqttQoS GrantedQoS);
