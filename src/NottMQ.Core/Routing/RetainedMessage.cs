using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Routing;

/// <summary>
/// Immutable snapshot of a retained MQTT application message for a single topic.
/// </summary>
public sealed class RetainedMessage
{
    public RetainedMessage(
        TopicName topic,
        ReadOnlyMemory<byte> payload,
        MqttQoS qualityOfService,
        DateTime storedAtUtc)
    {
        ArgumentNullException.ThrowIfNull(topic);
        if (qualityOfService is < MqttQoS.AtMostOnce or > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentOutOfRangeException(nameof(qualityOfService), qualityOfService, "Invalid MQTT QoS level.");
        }

        Topic = topic;
        Payload = payload.ToArray();
        QualityOfService = qualityOfService;
        StoredAtUtc = storedAtUtc;
    }

    public TopicName Topic { get; }

    public ReadOnlyMemory<byte> Payload { get; }

    public MqttQoS QualityOfService { get; }

    public DateTime StoredAtUtc { get; }

    public int EstimatedBytes => Payload.Length;
}
