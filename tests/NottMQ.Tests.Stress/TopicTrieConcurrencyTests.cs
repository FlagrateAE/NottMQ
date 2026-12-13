using FluentAssertions;
using NottMQ.Core.Routing;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Stress;

public class TopicTrieConcurrencyTests
{
    private static readonly string[] SharedFilters =
    [
        "a/b", "a/+", "+/b", "a/#", "#", "$s/a", "$s/#", "a/+/c"
    ];

    private static readonly string[] PublishTopics =
    [
        "a/b", "a/c", "x/b", "a/b/c", "$s/a", "$s/b", "z"
    ];

    // PP4: Concurrent operations across 8 threads (each owning disjoint clients) produce the exact same
    // final trie state and match results as running each thread's operations sequentially on the oracle.
    [Theory]
    [InlineData(101)]
    [InlineData(2026)]
    public void ConcurrentOperations_EndInSameStateAsSequentialOracle(int seed)
    {
        const int threadCount = 8;
        const int opsPerThread = 500;

        using var trie = new TopicTrie();
        var oracle = new SequentialRoutingOracle();

        // Pre-generate per-thread operation sequences so we can replay the exact same operations sequentially.
        var perThreadOps = new List<(int Kind, string Client, string Filter, string Topic, MqttQoS QoS)>[threadCount];
        for (int t = 0; t < threadCount; t++)
        {
            var rng = new Random(seed + t * 97);
            var ops = new List<(int, string, string, string, MqttQoS)>(opsPerThread);
            for (int i = 0; i < opsPerThread; i++)
            {
                int roll = rng.Next(100);
                string client = $"t{t}_c{rng.Next(4)}";
                string filter = SharedFilters[rng.Next(SharedFilters.Length)];
                string topic = PublishTopics[rng.Next(PublishTopics.Length)];
                MqttQoS qos = rng.Next(2) == 0 ? MqttQoS.AtMostOnce : MqttQoS.AtLeastOnce;

                int kind = roll < 45 ? 0 : roll < 70 ? 1 : roll < 75 ? 2 : 3;
                ops.Add((kind, client, filter, topic, qos));
            }
            perThreadOps[t] = ops;
        }

        using var barrier = new Barrier(threadCount);
        Exception?[] threadErrors = new Exception?[threadCount];

        var threads = Enumerable.Range(0, threadCount).Select(t => new Thread(() =>
        {
            try
            {
                barrier.SignalAndWait();
                foreach ((int kind, string client, string filter, string topic, MqttQoS qos) in perThreadOps[t])
                {
                    var sessionId = new SessionId(client, Guid.Empty);
                    switch (kind)
                    {
                        case 0:
                            trie.Subscribe(sessionId, TopicFilter.Parse(filter), qos);
                            break;
                        case 1:
                            trie.Unsubscribe(sessionId, TopicFilter.Parse(filter));
                            break;
                        case 2:
                            trie.UnsubscribeAll(sessionId);
                            break;
                        default:
                            trie.Match(TopicName.Parse(topic));
                            break;
                    }
                }
            }
            catch (Exception ex)
            {
                threadErrors[t] = ex;
            }
        })).ToArray();

        foreach (Thread thread in threads) thread.Start();
        foreach (Thread thread in threads) thread.Join();

        threadErrors.Should().AllSatisfy(e => e.Should().BeNull());

        // Replay each thread's per-client operations sequentially against the oracle (clients are disjoint across threads).
        for (int t = 0; t < threadCount; t++)
        {
            foreach ((int kind, string client, string filter, _, MqttQoS qos) in perThreadOps[t])
            {
                var sessionId = new SessionId(client, Guid.Empty);
                switch (kind)
                {
                    case 0:
                        oracle.TrySubscribe(sessionId, filter, qos);
                        break;
                    case 1:
                        oracle.Unsubscribe(sessionId, filter);
                        break;
                    case 2:
                        oracle.UnsubscribeAll(sessionId);
                        break;
                }
            }
        }

        trie.SubscriptionCount.Should().Be(oracle.SubscriptionCount);
        foreach (string topic in PublishTopics)
        {
            trie.Match(TopicName.Parse(topic)).Should().BeEquivalentTo(oracle.Match(topic));
        }

        // Remove all clients and verify complete pruning back to root.
        for (int t = 0; t < threadCount; t++)
        {
            for (int c = 0; c < 4; c++)
            {
                var sessionId = new SessionId($"t{t}_c{c}", Guid.Empty);
                trie.UnsubscribeAll(sessionId).Should().Be(oracle.UnsubscribeAll(sessionId));
            }
        }

        trie.SubscriptionCount.Should().Be(0);
        trie.NodeCount.Should().Be(1);
    }

    [Fact]
    public void ConcurrentMatchUnderHeavyStructuralChurn_CompletesWithoutDictionaryCorruption()
    {
        const int writerCount = 4;
        const int readerCount = 8;
        const int writerIterations = 1_500;

        using var trie = new TopicTrie();
        using var barrier = new Barrier(writerCount + readerCount);
        int writersDone = 0;
        Exception? firstError = null;

        TopicFilter hotFilter = TopicFilter.Parse("churn/hot");
        TopicFilter hotWildcard = TopicFilter.Parse("churn/+/leaf");
        TopicName hotTopic = TopicName.Parse("churn/hot");
        TopicName leafTopic = TopicName.Parse("churn/hot/leaf");

        var writers = Enumerable.Range(0, writerCount).Select(w => new Thread(() =>
        {
            try
            {
                barrier.SignalAndWait();
                var sessions = Enumerable.Range(0, 32).Select(i => SessionId.New($"w{w}_s{i}")).ToArray();

                for (int i = 0; i < writerIterations; i++)
                {
                    SessionId s = sessions[i % sessions.Length];
                    TopicFilter dynamicFilter = TopicFilter.Parse($"churn/w{w}/k{i % 64}");

                    trie.Subscribe(s, hotFilter, MqttQoS.AtMostOnce);
                    trie.Subscribe(s, hotWildcard, MqttQoS.AtLeastOnce);
                    trie.Subscribe(s, dynamicFilter, MqttQoS.AtMostOnce);

                    if ((i & 1) == 0)
                    {
                        trie.Unsubscribe(s, hotFilter);
                        trie.Unsubscribe(s, dynamicFilter);
                    }
                    else
                    {
                        trie.UnsubscribeAll(s);
                    }
                }

                foreach (SessionId s in sessions)
                {
                    trie.UnsubscribeAll(s);
                }
            }
            catch (Exception ex)
            {
                Interlocked.CompareExchange(ref firstError, ex, null);
            }
            finally
            {
                Interlocked.Increment(ref writersDone);
            }
        })).ToArray();

        var readers = Enumerable.Range(0, readerCount).Select(r => new Thread(() =>
        {
            try
            {
                barrier.SignalAndWait();
                int iteration = 0;
                while (Volatile.Read(ref writersDone) < writerCount && Volatile.Read(ref firstError) is null)
                {
                    trie.Match(hotTopic);
                    trie.Match(leafTopic);
                    trie.Match(TopicName.Parse($"churn/w{r % writerCount}/k{iteration++ % 64}"));
                }
            }
            catch (Exception ex)
            {
                Interlocked.CompareExchange(ref firstError, ex, null);
            }
        })).ToArray();

        foreach (Thread t in writers) t.Start();
        foreach (Thread t in readers) t.Start();
        foreach (Thread t in writers) t.Join();
        foreach (Thread t in readers) t.Join();

        firstError.Should().BeNull();
        trie.SubscriptionCount.Should().Be(0);
        trie.NodeCount.Should().Be(1);
    }
}
