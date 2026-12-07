using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Routing;

/// <summary>
/// Thread-safe MQTT Topic Trie supporting '+' and '#' wildcards, OASIS §4.7 '$' isolation,
/// and per-client max-QoS deduplication.
/// </summary>
public sealed class TopicTrie : IDisposable
{
    private readonly ReaderWriterLockSlim _lock = new(LockRecursionPolicy.NoRecursion);
    private readonly TopicTrieNode _root = new();
    private readonly Dictionary<string, HashSet<TopicFilter>> _clientFilters = new(StringComparer.Ordinal);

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

    /// <summary>
    /// Registers or updates a client subscription for the specified validated topic filter.
    /// Returns <c>true</c> if a new subscription was added, or <c>false</c> if an existing subscription's QoS was updated.
    /// </summary>
    public bool Subscribe(string clientId, TopicFilter topicFilter, MqttQoS qos)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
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

            bool added = current.AddOrUpdateSubscriber(clientId, qos);
            if (added)
            {
                _subscriptionCount++;

                if (!_clientFilters.TryGetValue(clientId, out HashSet<TopicFilter>? filters))
                {
                    filters = new HashSet<TopicFilter>();
                    _clientFilters[clientId] = filters;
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
    /// Removes a client subscription for the specified validated topic filter and prunes empty trie nodes.
    /// Returns <c>true</c> if the subscription existed and was removed.
    /// </summary>
    public bool Unsubscribe(string clientId, TopicFilter topicFilter)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
        ArgumentNullException.ThrowIfNull(topicFilter);

        _lock.EnterWriteLock();
        try
        {
            if (!UnsubscribeInternal(clientId, topicFilter))
            {
                return false;
            }

            if (_clientFilters.TryGetValue(clientId, out HashSet<TopicFilter>? filters))
            {
                filters.Remove(topicFilter);
                if (filters.Count == 0)
                {
                    _clientFilters.Remove(clientId);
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
    /// Removes all subscriptions belonging to <paramref name="clientId"/> and prunes empty trie nodes.
    /// Returns the number of subscriptions removed.
    /// </summary>
    public int UnsubscribeAll(string clientId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);

        _lock.EnterWriteLock();
        try
        {
            if (!_clientFilters.Remove(clientId, out HashSet<TopicFilter>? filters))
            {
                return 0;
            }

            int removed = 0;
            foreach (TopicFilter topicFilter in filters)
            {
                if (UnsubscribeInternal(clientId, topicFilter))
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
    /// Finds all clients matching the specified validated topic name, deduplicating by ClientId
    /// with the maximum granted QoS across overlapping subscriptions ([MQTT-3.3.5-1]).
    /// </summary>
    public IReadOnlyList<TopicMatch> Match(TopicName topicName)
    {
        ArgumentNullException.ThrowIfNull(topicName);

        IReadOnlyList<string> levels = topicName.Levels;
        bool isSystemTopic = topicName.IsSystemTopic;

        var matched = new Dictionary<string, MqttQoS>(StringComparer.Ordinal);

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
        foreach ((string clientId, MqttQoS qos) in matched)
        {
            results[index++] = new TopicMatch(clientId, qos);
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

    private bool UnsubscribeInternal(string clientId, TopicFilter topicFilter)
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

        if (!current.RemoveSubscriber(clientId))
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
        Dictionary<string, MqttQoS> matched)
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
        var actualClientFilters = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);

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
                foreach (string clientId in node.Subscribers.Keys)
                {
                    if (!actualClientFilters.TryGetValue(clientId, out HashSet<string>? set))
                    {
                        set = new HashSet<string>(StringComparer.Ordinal);
                        actualClientFilters[clientId] = set;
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

        foreach ((string clientId, HashSet<string> expectedFilters) in actualClientFilters)
        {
            if (!_clientFilters.TryGetValue(clientId, out HashSet<TopicFilter>? storedFilters) ||
                storedFilters.Count != expectedFilters.Count ||
                !storedFilters.All(f => expectedFilters.Contains(f.Value)))
            {
                throw new InvalidOperationException($"TopicTrie invariant violated: _clientFilters mismatch for client '{clientId}'.");
            }
        }
    }

    private static void CollectSubscribers(TopicTrieNode node, Dictionary<string, MqttQoS> matched)
    {
        if (node.Subscribers is null)
        {
            return;
        }

        foreach ((string clientId, MqttQoS qos) in node.Subscribers)
        {
            if (!matched.TryGetValue(clientId, out MqttQoS existingQos) || qos > existingQos)
            {
                matched[clientId] = qos;
            }
        }
    }
}
