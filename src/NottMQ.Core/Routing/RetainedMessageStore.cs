using NottMQ.Core.Configuration;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Core.Routing;

/// <summary>
/// Thread-safe in-memory store for MQTT v3.1.1 retained messages with OASIS §4.7 wildcard matching
/// and configurable count/byte capacity bounds.
/// </summary>
public sealed class RetainedMessageStore : IDisposable
{
    private readonly ReaderWriterLockSlim _lock = new(LockRecursionPolicy.NoRecursion);
    private readonly Dictionary<string, RetainedMessage> _messages = new(StringComparer.Ordinal);
    private readonly int _maxRetainedMessages;
    private readonly int _maxRetainedBytes;
    private readonly TimeProvider _timeProvider;

    private long _totalBytes;
    private int _disposed;

    public RetainedMessageStore(BrokerOptions? options = null, TimeProvider? timeProvider = null)
        : this(
            (options ?? new BrokerOptions()).MaxRetainedMessages,
            (options ?? new BrokerOptions()).MaxRetainedBytes,
            timeProvider)
    {
    }

    public RetainedMessageStore(int maxRetainedMessages, int maxRetainedBytes, TimeProvider? timeProvider = null)
    {
        _maxRetainedMessages = maxRetainedMessages;
        _maxRetainedBytes = maxRetainedBytes;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public int Count
    {
        get
        {
            ThrowIfDisposed();
            _lock.EnterReadLock();
            try
            {
                return _messages.Count;
            }
            finally
            {
                _lock.ExitReadLock();
            }
        }
    }

    public long TotalBytes
    {
        get
        {
            ThrowIfDisposed();
            _lock.EnterReadLock();
            try
            {
                return _totalBytes;
            }
            finally
            {
                _lock.ExitReadLock();
            }
        }
    }

    /// <summary>
    /// Stores or replaces the retained message for <paramref name="topic"/>.
    /// Per [MQTT-3.3.1-10] and [MQTT-3.3.1-11], a zero-byte payload clears any existing retained message
    /// and returns <c>false</c>. Returns <c>false</c> if capacity limits prevent storing the message.
    /// </summary>
    public bool Set(
        TopicName topic,
        ReadOnlyMemory<byte> payload,
        MqttQoS qualityOfService,
        DateTime? utcNow = null)
    {
        ArgumentNullException.ThrowIfNull(topic);
        if (qualityOfService is < MqttQoS.AtMostOnce or > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentOutOfRangeException(nameof(qualityOfService), qualityOfService, "Invalid MQTT QoS level.");
        }

        ThrowIfDisposed();

        if (payload.Length == 0)
        {
            Clear(topic);
            return false;
        }

        _lock.EnterWriteLock();
        try
        {
            ThrowIfDisposed();

            if (_messages.TryGetValue(topic.Value, out RetainedMessage? existing))
            {
                long nextBytes = _totalBytes - existing.EstimatedBytes + payload.Length;
                if (_maxRetainedBytes > 0 && nextBytes > _maxRetainedBytes)
                {
                    return false;
                }

                _messages[topic.Value] = new RetainedMessage(
                    topic,
                    payload,
                    qualityOfService,
                    utcNow ?? _timeProvider.GetUtcNow().UtcDateTime);
                _totalBytes = nextBytes;
                return true;
            }

            if (_maxRetainedMessages > 0 && _messages.Count >= _maxRetainedMessages)
            {
                return false;
            }

            if (_maxRetainedBytes > 0 && _totalBytes + payload.Length > _maxRetainedBytes)
            {
                return false;
            }

            var message = new RetainedMessage(
                topic,
                payload,
                qualityOfService,
                utcNow ?? _timeProvider.GetUtcNow().UtcDateTime);

            _messages.Add(topic.Value, message);
            _totalBytes += message.EstimatedBytes;
            return true;
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    /// <summary>
    /// Removes any retained message stored for <paramref name="topic"/>.
    /// </summary>
    public bool Clear(TopicName topic)
    {
        ArgumentNullException.ThrowIfNull(topic);
        ThrowIfDisposed();

        _lock.EnterWriteLock();
        try
        {
            ThrowIfDisposed();

            if (_messages.Remove(topic.Value, out RetainedMessage? removed))
            {
                _totalBytes -= removed.EstimatedBytes;
                return true;
            }

            return false;
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    /// <summary>
    /// Attempts to retrieve the retained message stored for an exact <paramref name="topic"/>.
    /// </summary>
    public bool TryGet(TopicName topic, out RetainedMessage? message)
    {
        ArgumentNullException.ThrowIfNull(topic);
        ThrowIfDisposed();

        _lock.EnterReadLock();
        try
        {
            return _messages.TryGetValue(topic.Value, out message);
        }
        finally
        {
            _lock.ExitReadLock();
        }
    }

    /// <summary>
    /// Returns all stored retained messages matching <paramref name="filter"/> per OASIS §4.7 rules,
    /// ordered lexicographically by topic name.
    /// </summary>
    public IReadOnlyList<RetainedMessage> Match(TopicFilter filter)
    {
        ArgumentNullException.ThrowIfNull(filter);
        ThrowIfDisposed();

        _lock.EnterReadLock();
        try
        {
            if (_messages.Count == 0)
            {
                return [];
            }

            var matches = new List<RetainedMessage>();
            foreach (RetainedMessage message in _messages.Values)
            {
                if (MatchesFilter(message.Topic, filter))
                {
                    matches.Add(message);
                }
            }

            matches.Sort(static (a, b) => string.CompareOrdinal(a.Topic.Value, b.Topic.Value));
            return matches;
        }
        finally
        {
            _lock.ExitReadLock();
        }
    }

    /// <summary>
    /// Removes all retained messages from the store.
    /// </summary>
    public void ClearAll()
    {
        ThrowIfDisposed();

        _lock.EnterWriteLock();
        try
        {
            ThrowIfDisposed();
            _messages.Clear();
            _totalBytes = 0;
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    /// <summary>
    /// Evaluates whether <paramref name="topic"/> matches <paramref name="filter"/> per OASIS MQTT v3.1.1 §4.7.
    /// </summary>
    internal static bool MatchesFilter(TopicName topic, TopicFilter filter)
    {
        IReadOnlyList<string> topicLevels = topic.Levels;
        IReadOnlyList<string> filterLevels = filter.Levels;

        // [MQTT-4.7.2-1] Leading '+' or '#' must not match topics beginning with '$'.
        if (topic.IsSystemTopic && (filterLevels[0] == "#" || filterLevels[0] == "+"))
        {
            return false;
        }

        for (int i = 0; i < filterLevels.Count; i++)
        {
            string filterLevel = filterLevels[i];
            if (filterLevel == "#")
            {
                return true;
            }

            if (i >= topicLevels.Count)
            {
                return false;
            }

            if (filterLevel == "+")
            {
                continue;
            }

            if (!string.Equals(filterLevel, topicLevels[i], StringComparison.Ordinal))
            {
                return false;
            }
        }

        return topicLevels.Count == filterLevels.Count;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        _lock.Dispose();
    }

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
    }
}
