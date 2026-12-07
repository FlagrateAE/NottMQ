using FluentAssertions;
using NottMQ.Core.Routing;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Core;

public class TopicTrieTests
{
    private static TopicFilter F(string filter) => TopicFilter.Parse(filter);
    private static TopicName T(string topic) => TopicName.Parse(topic);

    [Fact]
    public void Match_ExactTopics_IsCaseSensitiveAndPreservesSlashes()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("c1", F("Sport/Tennis"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("c2", F("/finance"), MqttQoS.AtLeastOnce).Should().BeTrue();
        trie.Subscribe("c3", F("a/"), MqttQoS.AtMostOnce).Should().BeTrue();

        trie.Match(T("Sport/Tennis")).Should().Equal(new TopicMatch("c1", MqttQoS.AtMostOnce));
        trie.Match(T("sport/tennis")).Should().BeEmpty();
        trie.Match(T("/finance")).Should().Equal(new TopicMatch("c2", MqttQoS.AtLeastOnce));
        trie.Match(T("finance")).Should().BeEmpty();
        trie.Match(T("a/")).Should().Equal(new TopicMatch("c3", MqttQoS.AtMostOnce));
        trie.Match(T("a")).Should().BeEmpty();
    }

    [Fact]
    public void Match_SingleLevelWildcard_FollowsOasisLevelRules()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("plusOnly", F("+"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("plusPlus", F("+/+"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("slashPlus", F("/+"), MqttQoS.AtLeastOnce).Should().BeTrue();
        trie.Subscribe("midPlus", F("a/+/c"), MqttQoS.AtMostOnce).Should().BeTrue();

        trie.Match(T("finance"))
            .Should().BeEquivalentTo([new TopicMatch("plusOnly", MqttQoS.AtMostOnce)]);

        // [MQTT-4.7.1.3] "+" does not match "/finance", while "+/+" and "/+" do.
        trie.Match(T("/finance"))
            .Should().BeEquivalentTo([
                new TopicMatch("plusPlus", MqttQoS.AtMostOnce),
                new TopicMatch("slashPlus", MqttQoS.AtLeastOnce)
            ]);

        trie.Match(T("/"))
            .Should().BeEquivalentTo([
                new TopicMatch("plusPlus", MqttQoS.AtMostOnce),
                new TopicMatch("slashPlus", MqttQoS.AtLeastOnce)
            ]);

        trie.Match(T("a/b/c")).Should().Equal(new TopicMatch("midPlus", MqttQoS.AtMostOnce));
        trie.Match(T("a//c")).Should().Equal(new TopicMatch("midPlus", MqttQoS.AtMostOnce));
        trie.Match(T("a/c")).Should().Equal(new TopicMatch("plusPlus", MqttQoS.AtMostOnce));
        trie.Match(T("a/b/c/d")).Should().BeEmpty();
    }

    [Fact]
    public void Match_MultiLevelWildcard_MatchesParentAndAllDescendants()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("player1All", F("sport/tennis/player1/#"), MqttQoS.AtLeastOnce).Should().BeTrue();
        trie.Subscribe("slashHash", F("/#"), MqttQoS.AtMostOnce).Should().BeTrue();

        // [MQTT-4.7.1.2] "sport/tennis/player1/#" matches parent level and deeper levels.
        trie.Match(T("sport/tennis/player1")).Should().Equal(new TopicMatch("player1All", MqttQoS.AtLeastOnce));
        trie.Match(T("sport/tennis/player1/ranking")).Should().Equal(new TopicMatch("player1All", MqttQoS.AtLeastOnce));
        trie.Match(T("sport/tennis/player1/score/wimbledon")).Should().Equal(new TopicMatch("player1All", MqttQoS.AtLeastOnce));
        trie.Match(T("sport/tennis")).Should().BeEmpty();

        trie.Match(T("/")).Should().Equal(new TopicMatch("slashHash", MqttQoS.AtMostOnce));
        trie.Match(T("/a/b")).Should().Equal(new TopicMatch("slashHash", MqttQoS.AtMostOnce));
        trie.Match(T("a")).Should().BeEmpty();
    }

    [Fact]
    public void Match_SystemDollarTopics_AreIsolatedFromLeadingWildcards()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("rootHash", F("#"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("rootPlus", F("+"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("leadingPlus", F("+/monitor/Clients"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("leadingPlusHash", F("+/#"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("sysHash", F("$SYS/#"), MqttQoS.AtLeastOnce).Should().BeTrue();
        trie.Subscribe("sysMidPlus", F("$SYS/monitor/+"), MqttQoS.AtMostOnce).Should().BeTrue();

        // [MQTT-4.7.2-1] Filters starting with '+' or '#' MUST NOT match '$' topics.
        trie.Match(T("$SYS"))
            .Should().BeEquivalentTo([new TopicMatch("sysHash", MqttQoS.AtLeastOnce)]);

        trie.Match(T("$SYS/monitor/Clients"))
            .Should().BeEquivalentTo([
                new TopicMatch("sysHash", MqttQoS.AtLeastOnce),
                new TopicMatch("sysMidPlus", MqttQoS.AtMostOnce)
            ]);
    }

    [Fact]
    public void Match_OverlappingSubscriptions_DeduplicatesClientWithMaxQoS()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("c1", F("#"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("c1", F("sport/+"), MqttQoS.AtLeastOnce).Should().BeTrue();
        trie.Subscribe("c1", F("sport/tennis"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("c2", F("sport/#"), MqttQoS.AtMostOnce).Should().BeTrue();

        IReadOnlyList<TopicMatch> matches = trie.Match(T("sport/tennis"));

        matches.Should().BeEquivalentTo([
            new TopicMatch("c1", MqttQoS.AtLeastOnce),
            new TopicMatch("c2", MqttQoS.AtMostOnce)
        ]);
    }

    [Fact]
    public void Subscribe_DuplicateClientFilter_UpdatesQoSWithoutDuplicatingCount()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("c1", F("sensors/temp"), MqttQoS.AtMostOnce).Should().BeTrue();
        int initialNodes = trie.NodeCount;

        trie.Subscribe("c1", F("sensors/temp"), MqttQoS.AtLeastOnce).Should().BeFalse();
        trie.SubscriptionCount.Should().Be(1);
        trie.NodeCount.Should().Be(initialNodes);
        trie.Match(T("sensors/temp")).Should().Equal(new TopicMatch("c1", MqttQoS.AtLeastOnce));

        // Downgrading QoS also updates stored subscription.
        trie.Subscribe("c1", F("sensors/temp"), MqttQoS.AtMostOnce).Should().BeFalse();
        trie.SubscriptionCount.Should().Be(1);
        trie.Match(T("sensors/temp")).Should().Equal(new TopicMatch("c1", MqttQoS.AtMostOnce));
    }

    [Fact]
    public void Subscribe_InvalidQoS_ThrowsArgumentOutOfRangeException()
    {
        using var trie = new TopicTrie();

        Action act = () => trie.Subscribe("c1", F("a/b"), (MqttQoS)3);
        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void Unsubscribe_PrunesEmptyBranchesCompletely()
    {
        using var trie = new TopicTrie();
        trie.NodeCount.Should().Be(1);

        trie.Subscribe("c1", F("a/b/c/d/e"), MqttQoS.AtLeastOnce).Should().BeTrue();
        trie.NodeCount.Should().Be(6);
        trie.SubscriptionCount.Should().Be(1);

        trie.Unsubscribe("c1", F("a/b/c/d/e")).Should().BeTrue();
        trie.NodeCount.Should().Be(1);
        trie.SubscriptionCount.Should().Be(0);
        trie.Match(T("a/b/c/d/e")).Should().BeEmpty();
    }

    [Fact]
    public void Unsubscribe_SharedPrefixAndIntermediateSubscriptions_PrunesOnlyEmptyNodes()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("c1", F("a/b/c"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("c2", F("a/b/d"), MqttQoS.AtLeastOnce).Should().BeTrue();
        trie.NodeCount.Should().Be(5); // root, a, b, c, d

        trie.Unsubscribe("c1", F("a/b/c")).Should().BeTrue();
        trie.NodeCount.Should().Be(4); // root, a, b, d
        trie.SubscriptionCount.Should().Be(1);
        trie.Match(T("a/b/c")).Should().BeEmpty();
        trie.Match(T("a/b/d")).Should().Equal(new TopicMatch("c2", MqttQoS.AtLeastOnce));

        trie.Unsubscribe("c2", F("a/b/d")).Should().BeTrue();
        trie.NodeCount.Should().Be(1);
        trie.SubscriptionCount.Should().Be(0);
    }

    [Fact]
    public void Unsubscribe_WildcardsAndIntermediateParent_PrunesCleanly()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("c1", F("a/+"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("c1", F("a/+/b"), MqttQoS.AtLeastOnce).Should().BeTrue();
        trie.Subscribe("c1", F("a/#"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.NodeCount.Should().Be(5); // root, a, +, b, #

        // Unsubscribing parent "a/+" must keep "a/+/b" intact.
        trie.Unsubscribe("c1", F("a/+")).Should().BeTrue();
        trie.NodeCount.Should().Be(5);
        trie.Match(T("a/x/b")).Should().Equal(new TopicMatch("c1", MqttQoS.AtLeastOnce));

        trie.Unsubscribe("c1", F("a/+/b")).Should().BeTrue();
        trie.NodeCount.Should().Be(3); // root, a, #

        trie.Unsubscribe("c1", F("a/#")).Should().BeTrue();
        trie.NodeCount.Should().Be(1);
        trie.SubscriptionCount.Should().Be(0);
    }

    [Fact]
    public void Unsubscribe_NonExistent_ReturnsFalse()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("c1", F("a/b"), MqttQoS.AtMostOnce).Should().BeTrue();

        trie.Unsubscribe("c1", F("a/c")).Should().BeFalse();
        trie.Unsubscribe("c1", F("x/y/z")).Should().BeFalse();
        trie.Unsubscribe("c2", F("a/b")).Should().BeFalse();
        trie.Unsubscribe("c1", F("a/+")).Should().BeFalse();
        trie.Unsubscribe("c1", F("a/#")).Should().BeFalse();

        trie.SubscriptionCount.Should().Be(1);
        trie.NodeCount.Should().Be(3);
    }

    [Fact]
    public void UnsubscribeAll_RemovesAllClientFiltersAndPrunesNodes()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("c1", F("a/b"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("c1", F("x/+/z"), MqttQoS.AtLeastOnce).Should().BeTrue();
        trie.Subscribe("c1", F("m/#"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("c1", F("#"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("c2", F("a/b"), MqttQoS.AtMostOnce).Should().BeTrue();

        int removed = trie.UnsubscribeAll("c1");

        removed.Should().Be(4);
        trie.SubscriptionCount.Should().Be(1);
        trie.NodeCount.Should().Be(3); // root, a, b (c2)
        trie.Match(T("a/b")).Should().Equal(new TopicMatch("c2", MqttQoS.AtMostOnce));
        trie.Match(T("x/y/z")).Should().BeEmpty();
        trie.Match(T("m/n")).Should().BeEmpty();

        trie.UnsubscribeAll("c1").Should().Be(0);
        trie.UnsubscribeAll("c2").Should().Be(1);
        trie.NodeCount.Should().Be(1);
        trie.SubscriptionCount.Should().Be(0);
    }

    [Fact]
    public void Dispose_CalledMultipleTimes_IsIdempotent()
    {
        var trie = new TopicTrie();
        trie.Dispose();
        trie.Dispose();
    }

    [Fact]
    public void Match_AnyDollarTopic_IsIsolatedFromLeadingWildcards()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("rootHash", F("#"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.Subscribe("leadingPlus", F("+/x"), MqttQoS.AtMostOnce).Should().BeTrue();

        trie.Match(T("$internal/x")).Should().BeEmpty();
    }

    // Hypothesis test H8: 65,535-byte topic with 65,536 empty levels must not stack overflow.
    [Fact]
    public void Match_DeepestPossibleTopic_DoesNotOverflowStack()
    {
        using var trie = new TopicTrie();
        trie.Subscribe("c1", F("#"), MqttQoS.AtMostOnce);
        TopicName deepTopic = T(new string('/', ushort.MaxValue));

        IReadOnlyList<TopicMatch> matches = [];
        var worker = new Thread(() => matches = trie.Match(deepTopic), maxStackSize: 1024 * 1024);
        worker.Start();
        worker.Join();

        matches.Should().Equal(new TopicMatch("c1", MqttQoS.AtMostOnce));
    }

    [Fact]
    public void Subscribe_WhitespaceClientId_SucceedsAndMatches()
    {
        using var trie = new TopicTrie();

        trie.Subscribe(" ", F("sensors/temp"), MqttQoS.AtLeastOnce).Should().BeTrue();
        trie.Match(T("sensors/temp")).Should().Equal(new TopicMatch(" ", MqttQoS.AtLeastOnce));
        trie.Unsubscribe(" ", F("sensors/temp")).Should().BeTrue();
        trie.Match(T("sensors/temp")).Should().BeEmpty();

        trie.Subscribe(" ", F("sensors/#"), MqttQoS.AtMostOnce).Should().BeTrue();
        trie.UnsubscribeAll(" ").Should().Be(1);
        trie.Match(T("sensors/temp")).Should().BeEmpty();
    }
}
