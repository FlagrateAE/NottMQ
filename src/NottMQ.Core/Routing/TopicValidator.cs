using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Routing;

/// <summary>
/// Validates MQTT v3.1.1 Topic Names and Topic Filters per OASIS section 4.7.
/// </summary>
public static class TopicValidator
{
    /// <summary>
    /// Validates an MQTT Topic Name (used in PUBLISH packets).
    /// Must be non-empty and must not contain wildcards ('+', '#') or U+0000.
    /// </summary>
    public static bool IsValidTopicName(string? topicName) =>
        TopicName.TryCreate(topicName, out _);

    /// <summary>
    /// Validates an MQTT Topic Filter (used in SUBSCRIBE and UNSUBSCRIBE packets).
    /// Must be non-empty, must not contain U+0000, and must obey '+' and '#' placement rules.
    /// </summary>
    public static bool IsValidTopicFilter(string? topicFilter) =>
        TopicFilter.TryCreate(topicFilter, out _);

    /// <summary>
    /// Splits a non-empty MQTT topic name or filter into hierarchy levels, preserving empty segments.
    /// </summary>
    public static string[] SplitLevels(string topic)
    {
        ArgumentException.ThrowIfNullOrEmpty(topic);
        return topic.Split('/');
    }
}
