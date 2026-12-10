using System.Diagnostics.CodeAnalysis;

namespace NottMQ.Protocol.Primitives;

/// <summary>
/// Represents a validated MQTT v3.1.1 Topic Filter (OASIS section 4.7).
/// Guaranteed to be non-empty, free of U+0000, and compliant with '+' and '#' wildcard rules.
/// </summary>
public sealed class TopicFilter : IEquatable<TopicFilter>
{
    private readonly string[] _levels;

    private TopicFilter(string value, string[] levels)
    {
        Value = value;
        _levels = levels;
    }

    public string Value { get; }

    public IReadOnlyList<string> Levels => _levels;

    public static bool TryCreate(string? value, [NotNullWhen(true)] out TopicFilter? topicFilter)
    {
        if (string.IsNullOrEmpty(value) || !TopicName.IsValidMqttTopicString(value))
        {
            topicFilter = null;
            return false; // [MQTT-4.7.3-1], [MQTT-4.7.3-2]
        }

        string[] levels = value.Split('/');
        for (int i = 0; i < levels.Length; i++)
        {
            string level = levels[i];

            if (level.Contains('#'))
            {
                // [MQTT-4.7.1-2] '#' must occupy an entire level and be the last level.
                if (level.Length != 1 || i != levels.Length - 1)
                {
                    topicFilter = null;
                    return false;
                }
            }

            if (level.Contains('+') && level.Length != 1)
            {
                // [MQTT-4.7.1-3] '+' must occupy an entire level by itself.
                topicFilter = null;
                return false;
            }
        }

        topicFilter = new TopicFilter(value, levels);
        return true;
    }

    public static TopicFilter Parse(string value)
    {
        if (!TryCreate(value, out TopicFilter? topicFilter))
        {
            throw new ArgumentException($"Invalid MQTT Topic Filter: '{value}'.", nameof(value));
        }

        return topicFilter;
    }

    public bool Equals(TopicFilter? other) =>
        other is not null && StringComparer.Ordinal.Equals(Value, other.Value);

    public override bool Equals(object? obj) => obj is TopicFilter other && Equals(other);

    public override int GetHashCode() => StringComparer.Ordinal.GetHashCode(Value);

    public override string ToString() => Value;

    public static bool operator ==(TopicFilter? left, TopicFilter? right) => Equals(left, right);

    public static bool operator !=(TopicFilter? left, TopicFilter? right) => !Equals(left, right);
}
