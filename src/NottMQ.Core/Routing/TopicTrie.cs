using NottMQ.Core.Sessions;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Routing;

/// <summary>
/// Thread-safe MQTT Topic Trie supporting '+' and '#' wildcards, OASIS §4.7 '$' isolation,
/// and per-session max-QoS deduplication.
/// </summary>
public sealed class TopicTrie : IDisposable
{
    private readonly ReaderWriterLockSlim _lock = new(LockRecursionPolicy.NoRecursion);
    private readonly TopicTrieNode _root = new();
    private readonly Dictionary<SessionId, HashSet<TopicFilter>> _clientFilters = new();

    private int _nodeCount = 1; // Includes root node.
    private int _subscriptionCount;
    private int _disposed;

    internal static bool EnableInvariantChecks { get; set; }

    public int NodeCount
    {
        get
        {
            _lock.EnterReadLock();
            try
            {
                return _nodeCount;
            }
            finally
            {
                _lock.ExitReadLock();
            }
        }
    }

    public int SubscriptionCount
    {
        get
        {
            _lock.EnterReadLock();
            try
            {
                return _subscriptionCount;
            }
            finally
            {
                _lock.ExitReadLock();
            }
        }
    }

    public int GetSubscriptionCount(SessionId sessionId)
    {
        _lock.EnterReadLock();
        try
        {
            return _clientFilters.TryGetValue(sessionId, out HashSet<TopicFilter>? filters)
                ? filters.Count
                : 0;
        }
        finally
        {
            _lock.ExitReadLock();
        }
    }

    public bool HasSubscription(SessionId sessionId, TopicFilter topicFilter)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);

        _lock.EnterReadLock();
        try
        {
            return _clientFilters.TryGetValue(sessionId, out HashSet<TopicFilter>? filters) &&
                   filters.Contains(topicFilter);
        }
        finally
        {
            _lock.ExitReadLock();
        }
    }

    /// <summary>
    /// Registers or updates a session subscription for the specified validated topic filter.
    /// Returns <c>true</c> if a new subscription was added, or <c>false</c> if an existing subscription's QoS was updated.
    /// </summary>
    public bool Subscribe(SessionId sessionId, TopicFilter topicFilter, MqttQoS qos)
    {
        ArgumentException.ThrowIfNullOrEmpty(sessionId.ClientId);
        ArgumentNullException.ThrowIfNull(topicFilter);

        if (qos is < MqttQoS.AtMostOnce or > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentOutOfRangeException(nameof(qos), qos, "Invalid MQTT QoS level.");
        }

        IReadOnlyList<string> levels = topicFilter.Levels;

        _lock.EnterWriteLock();
        try
        {
            TopicTrieNode current = _root;

            foreach (string level in levels)
            {
                if (level == "#")
                {
                    if (current.MultiLevelWildcard is null)
                    {
                        current.MultiLevelWildcard = new TopicTrieNode();
                        _nodeCount++;
                    }

                    current = current.MultiLevelWildcard;
                    break;
                }

                if (level == "+")
                {
                    if (current.SingleLevelWildcard is null)
                    {
                        current.SingleLevelWildcard = new TopicTrieNode();
                        _nodeCount++;
                    }

                    current = current.SingleLevelWildcard;
                }
                else
                {
                    current = current.GetOrAddChild(level, out bool created);
                    if (created)
                    {
                        _nodeCount++;
                    }
                }
            }

            bool added = current.AddOrUpdateSubscriber(sessionId, qos);
            if (added)
            {
                _subscriptionCount++;

                if (!_clientFilters.TryGetValue(sessionId, out HashSet<TopicFilter>? filters))
                {
                    filters = new HashSet<TopicFilter>();
                    _clientFilters[sessionId] = filters;
                }

                filters.Add(topicFilter);
            }

            if (EnableInvariantChecks)
            {
                CheckInvariants();
            }

            return added;
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    /// <summary>
    /// Removes a session subscription for the specified validated topic filter and prunes empty trie nodes.
    /// Returns <c>true</c> if the subscription existed and was removed.
    /// </summary>
    public bool Unsubscribe(SessionId sessionId, TopicFilter topicFilter)
    {
        ArgumentException.ThrowIfNullOrEmpty(sessionId.ClientId);
        ArgumentNullException.ThrowIfNull(topicFilter);

        _lock.EnterWriteLock();
        try
        {
            if (!UnsubscribeInternal(sessionId, topicFilter))
            {
                return false;
            }

            if (_clientFilters.TryGetValue(sessionId, out HashSet<TopicFilter>? filters))
            {
                filters.Remove(topicFilter);
                if (filters.Count == 0)
                {
                    _clientFilters.Remove(sessionId);
                }
            }

            if (EnableInvariantChecks)
            {
                CheckInvariants();
            }

            return true;
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    /// <summary>
    /// Removes all subscriptions belonging to <paramref name="sessionId"/> and prunes empty trie nodes.
    /// Returns the number of subscriptions removed.
    /// </summary>
    public int UnsubscribeAll(SessionId sessionId)
    {
        ArgumentException.ThrowIfNullOrEmpty(sessionId.ClientId);

        _lock.EnterWriteLock();
        try
        {
            if (!_clientFilters.Remove(sessionId, out HashSet<TopicFilter>? filters))
            {
                return 0;
            }

            int removed = 0;
            foreach (TopicFilter topicFilter in filters)
            {
                if (UnsubscribeInternal(sessionId, topicFilter))
                {
                    removed++;
                }
            }

            if (EnableInvariantChecks)
            {
                CheckInvariants();
            }

            return removed;
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    /// <summary>
    /// Finds all sessions matching the specified validated topic name, deduplicating by <see cref="SessionId"/>
    /// with the maximum granted QoS across overlapping subscriptions ([MQTT-3.3.5-1]).
    /// </summary>
    public IReadOnlyList<TopicMatch> Match(TopicName topicName)
    {
        ArgumentNullException.ThrowIfNull(topicName);

        IReadOnlyList<string> levels = topicName.Levels;
        bool isSystemTopic = topicName.IsSystemTopic;

        var matched = new Dictionary<SessionId, MqttQoS>();

        _lock.EnterReadLock();
        try
        {
            MatchIterative(_root, levels, isSystemTopic, matched);
        }
        finally
        {
            _lock.ExitReadLock();
        }

        if (matched.Count == 0)
        {
            return [];
        }

        var results = new TopicMatch[matched.Count];
        int index = 0;
        foreach ((SessionId sessionId, MqttQoS qos) in matched)
        {
            results[index++] = new TopicMatch(sessionId, qos);
        }

        return results;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _lock.Dispose();
        }
    }

    private bool UnsubscribeInternal(SessionId sessionId, TopicFilter topicFilter)
    {
        IReadOnlyList<string> levels = topicFilter.Levels;
        var path = new List<(TopicTrieNode Parent, string Level, TopicTrieNode Child)>(levels.Count);
        TopicTrieNode current = _root;

        for (int i = 0; i < levels.Count; i++)
        {
            string level = levels[i];
            TopicTrieNode? next;

            if (level == "#")
            {
                next = current.MultiLevelWildcard;
                if (next is null)
                {
                    return false;
                }

                path.Add((current, level, next));
                current = next;
                break;
            }

            if (level == "+")
            {
                next = current.SingleLevelWildcard;
                if (next is null)
                {
                    return false;
                }

                path.Add((current, level, next));
                current = next;
            }
            else
            {
                if (!current.TryGetChild(level, out next))
                {
                    return false;
                }

                path.Add((current, level, next));
                current = next;
            }
        }

        if (!current.RemoveSubscriber(sessionId))
        {
            return false;
        }

        _subscriptionCount--;

        for (int i = path.Count - 1; i >= 0; i--)
        {
            (TopicTrieNode parent, string level, TopicTrieNode child) = path[i];
            if (!child.IsEmpty)
            {
                break;
            }

            if (level == "#")
            {
                parent.MultiLevelWildcard = null;
            }
            else if (level == "+")
            {
                parent.SingleLevelWildcard = null;
            }
            else
            {
                parent.RemoveChild(level);
            }

            _nodeCount--;
        }

        return true;
    }

    private static void MatchIterative(
        TopicTrieNode root,
        IReadOnlyList<string> levels,
        bool isSystemTopic,
        Dictionary<SessionId, MqttQoS> matched)
    {
        var stack = new Stack<(TopicTrieNode Node, int Depth)>();
        stack.Push((root, 0));

        while (stack.Count > 0)
        {
            (TopicTrieNode node, int depth) = stack.Pop();

            // [MQTT-4.7.2-1] Filters starting with '+' or '#' MUST NOT match '$' system topics.
            bool allowWildcard = depth > 0 || !isSystemTopic;

            if (allowWildcard && node.MultiLevelWildcard is not null)
            {
                CollectSubscribers(node.MultiLevelWildcard, matched);
            }

            if (depth == levels.Count)
            {
                CollectSubscribers(node, matched);
                continue;
            }

            if (allowWildcard && node.SingleLevelWildcard is not null)
            {
                stack.Push((node.SingleLevelWildcard, depth + 1));
            }

            if (node.TryGetChild(levels[depth], out TopicTrieNode? exactChild))
            {
                stack.Push((exactChild, depth + 1));
            }
        }
    }

    private void CheckInvariants()
    {
        int actualNodes = 0;
        int actualSubscriptions = 0;
        var actualClientFilters = new Dictionary<SessionId, HashSet<string>>();

        var stack = new Stack<(TopicTrieNode Node, bool IsRoot, string? FilterPath)>();
        stack.Push((_root, true, null));

        while (stack.Count > 0)
        {
            (TopicTrieNode node, bool isRoot, string? filterPath) = stack.Pop();
            actualNodes++;

            if (!isRoot && node.IsEmpty)
            {
                throw new InvalidOperationException($"TopicTrie invariant violated: empty non-root node at '{filterPath}'.");
            }

            if (node.Subscribers is not null)
            {
                if (filterPath is null)
                {
                    throw new InvalidOperationException("TopicTrie invariant violated: root node cannot hold subscribers.");
                }

                actualSubscriptions += node.Subscribers.Count;
                foreach (SessionId sessionId in node.Subscribers.Keys)
                {
                    if (!actualClientFilters.TryGetValue(sessionId, out HashSet<string>? set))
                    {
                        set = new HashSet<string>(StringComparer.Ordinal);
                        actualClientFilters[sessionId] = set;
                    }

                    set.Add(filterPath);
                }
            }

            if (node.MultiLevelWildcard is not null)
            {
                string nextPath = filterPath is null ? "#" : $"{filterPath}/#";
                stack.Push((node.MultiLevelWildcard, false, nextPath));
            }

            if (node.SingleLevelWildcard is not null)
            {
                string nextPath = filterPath is null ? "+" : $"{filterPath}/+";
                stack.Push((node.SingleLevelWildcard, false, nextPath));
            }

            if (node.Children is not null)
            {
                foreach ((string level, TopicTrieNode child) in node.Children)
                {
                    string nextPath = filterPath is null ? level : $"{filterPath}/{level}";
                    stack.Push((child, false, nextPath));
                }
            }
        }

        if (actualNodes != _nodeCount)
        {
            throw new InvalidOperationException($"TopicTrie invariant violated: _nodeCount={_nodeCount}, actual={actualNodes}.");
        }

        if (actualSubscriptions != _subscriptionCount)
        {
            throw new InvalidOperationException($"TopicTrie invariant violated: _subscriptionCount={_subscriptionCount}, actual={actualSubscriptions}.");
        }

        if (actualClientFilters.Count != _clientFilters.Count)
        {
            throw new InvalidOperationException($"TopicTrie invariant violated: _clientFilters.Count={_clientFilters.Count}, actual={actualClientFilters.Count}.");
        }

        foreach ((SessionId sessionId, HashSet<string> expectedFilters) in actualClientFilters)
        {
            if (!_clientFilters.TryGetValue(sessionId, out HashSet<TopicFilter>? storedFilters) ||
                storedFilters.Count != expectedFilters.Count ||
                !storedFilters.All(f => expectedFilters.Contains(f.Value)))
            {
                throw new InvalidOperationException($"TopicTrie invariant violated: _clientFilters mismatch for session '{sessionId}'.");
            }
        }
    }

    private static void CollectSubscribers(TopicTrieNode node, Dictionary<SessionId, MqttQoS> matched)
    {
        if (node.Subscribers is null)
        {
            return;
        }

        foreach ((SessionId sessionId, MqttQoS qos) in node.Subscribers)
        {
            if (!matched.TryGetValue(sessionId, out MqttQoS existingQos) || qos > existingQos)
            {
                matched[sessionId] = qos;
            }
        }
    }
}
