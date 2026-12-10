using System.Diagnostics.CodeAnalysis;

namespace NottMQ.Protocol.Primitives;

/// <summary>
/// Represents a validated MQTT v3.1.1 Topic Name (OASIS section 4.7).
/// Guaranteed to be non-empty and free of wildcards ('+', '#') and U+0000.
/// </summary>
public sealed class TopicName : IEquatable<TopicName>
{
    private readonly string[] _levels;

    private TopicName(string value, string[] levels)
    {
        Value = value;
        _levels = levels;
    }

    public string Value { get; }

    public IReadOnlyList<string> Levels => _levels;

    public bool IsSystemTopic => Value[0] == '$';

    public static bool TryCreate(string? value, [NotNullWhen(true)] out TopicName? topicName)
    {
        if (string.IsNullOrEmpty(value) || !IsValidMqttTopicString(value))
        {
            topicName = null;
            return false; // [MQTT-4.7.3-1], [MQTT-4.7.3-2]
        }

        foreach (char c in value)
        {
            if (c == '+' || c == '#')
            {
                topicName = null;
                return false; // [MQTT-4.7.1-1]
            }
        }

        topicName = new TopicName(value, value.Split('/'));
        return true;
    }

    internal static bool IsValidMqttTopicString(string value)
    {
        int utf8Bytes = 0;
        for (int i = 0; i < value.Length; i++)
        {
            char c = value[i];
            if (c == '\0')
            {
                return false;
            }

            if (char.IsHighSurrogate(c))
            {
                if (i + 1 >= value.Length || !char.IsLowSurrogate(value[i + 1]))
                {
                    return false;
                }

                i++;
                utf8Bytes += 4;
            }
            else if (char.IsLowSurrogate(c))
            {
                return false;
            }
            else if (c < 0x80)
            {
                utf8Bytes += 1;
            }
            else if (c < 0x800)
            {
                utf8Bytes += 2;
            }
            else
            {
                utf8Bytes += 3;
            }

            if (utf8Bytes > ushort.MaxValue)
            {
                return false;
            }
        }

        return true;
    }

    public static TopicName Parse(string value)
    {
        if (!TryCreate(value, out TopicName? topicName))
        {
            throw new ArgumentException($"Invalid MQTT Topic Name: '{value}'.", nameof(value));
        }

        return topicName;
    }

    public bool Equals(TopicName? other) =>
        other is not null && StringComparer.Ordinal.Equals(Value, other.Value);

    public override bool Equals(object? obj) => obj is TopicName other && Equals(other);

    public override int GetHashCode() => StringComparer.Ordinal.GetHashCode(Value);

    public override string ToString() => Value;

    public static bool operator ==(TopicName? left, TopicName? right) => Equals(left, right);

    public static bool operator !=(TopicName? left, TopicName? right) => !Equals(left, right);
}
