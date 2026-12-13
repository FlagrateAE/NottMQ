using System.Text.RegularExpressions;
using NottMQ.Core.Routing;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Stress;

/// <summary>
/// Simple deterministic reference oracle backed by a plain list under a lock
/// for differential verification of <see cref="TopicTrie"/>.
/// Uses independent OASIS §4.7 regular expressions rather than calling production validators.
/// </summary>
public sealed partial class SequentialRoutingOracle
{
    [GeneratedRegex(@"^(?!$)(?:[^+#/\0]*|\+)?(?:/(?:[^+#/\0]*|\+))*(?:/#)?$|^#$")]
    private static partial Regex IndependentFilterRegex();

    [GeneratedRegex(@"^[^+#\0]+$")]
    private static partial Regex IndependentTopicNameRegex();

    private static bool IsValidFilter(string? filter) =>
        !string.IsNullOrEmpty(filter) && IndependentFilterRegex().IsMatch(filter);

    private static bool IsValidTopicName(string? topic) =>
        !string.IsNullOrEmpty(topic) && IndependentTopicNameRegex().IsMatch(topic);
    private readonly Lock _gate = new();
    private readonly List<SubscriptionEntry> _subscriptions = [];

    public int SubscriptionCount
    {
        get
        {
            lock (_gate)
            {
                return _subscriptions.Count;
            }
        }
    }

    public bool TrySubscribe(SessionId sessionId, string topicFilter, MqttQoS qos)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId.ClientId);

        if (!IsValidFilter(topicFilter))
        {
            return false;
        }

        lock (_gate)
        {
            for (int i = 0; i < _subscriptions.Count; i++)
            {
                SubscriptionEntry entry = _subscriptions[i];
                if (entry.SessionId == sessionId &&
                    string.Equals(entry.TopicFilter, topicFilter, StringComparison.Ordinal))
                {
                    _subscriptions[i] = entry with { QoS = qos };
                    return true;
                }
            }

            _subscriptions.Add(new SubscriptionEntry(sessionId, topicFilter, qos));
            return true;
        }
    }

    public bool Unsubscribe(SessionId sessionId, string topicFilter)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId.ClientId);

        if (!IsValidFilter(topicFilter))
        {
            return false;
        }

        lock (_gate)
        {
            for (int i = 0; i < _subscriptions.Count; i++)
            {
                SubscriptionEntry entry = _subscriptions[i];
                if (entry.SessionId == sessionId &&
                    string.Equals(entry.TopicFilter, topicFilter, StringComparison.Ordinal))
                {
                    _subscriptions.RemoveAt(i);
                    return true;
                }
            }

            return false;
        }
    }

    public int UnsubscribeAll(SessionId sessionId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId.ClientId);

        lock (_gate)
        {
            return _subscriptions.RemoveAll(e => e.SessionId == sessionId);
        }
    }

    public IReadOnlyList<TopicMatch> Match(string topicName)
    {
        ArgumentNullException.ThrowIfNull(topicName);

        if (!IsValidTopicName(topicName))
        {
            return Array.Empty<TopicMatch>();
        }

        var matched = new Dictionary<SessionId, MqttQoS>();

        lock (_gate)
        {
            foreach (SubscriptionEntry entry in _subscriptions)
            {
                if (!MatchesFilter(entry.TopicFilter, topicName))
                {
                    continue;
                }

                if (!matched.TryGetValue(entry.SessionId, out MqttQoS existing) || entry.QoS > existing)
                {
                    matched[entry.SessionId] = entry.QoS;
                }
            }
        }

        return matched.Select(kvp => new TopicMatch(kvp.Key, kvp.Value)).ToArray();
    }

    public static bool MatchesFilter(string filter, string topic)
    {
        if (!IsValidFilter(filter) || !IsValidTopicName(topic))
        {
            return false;
        }

        // [MQTT-4.7.2-1]
        if (topic[0] == '$' && (filter[0] == '+' || filter[0] == '#'))
        {
            return false;
        }

        string[] filterLevels = filter.Split('/');
        string[] topicLevels = topic.Split('/');

        for (int i = 0; i < filterLevels.Length; i++)
        {
            string f = filterLevels[i];

            if (f == "#")
            {
                return true;
            }

            if (i >= topicLevels.Length)
            {
                return false;
            }

            if (f != "+" && !string.Equals(f, topicLevels[i], StringComparison.Ordinal))
            {
                return false;
            }
        }

        return filterLevels.Length == topicLevels.Length;
    }

    private readonly record struct SubscriptionEntry(SessionId SessionId, string TopicFilter, MqttQoS QoS);
}
