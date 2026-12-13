using System.Text.RegularExpressions;
using FluentAssertions;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Tests.Unit.Protocol;

public partial class ValidatedPrimitivesTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(42)]
    [InlineData(ushort.MaxValue)]
    public void PacketId_TryCreate_ValidNonZero_Succeeds(ushort value)
    {
        PacketId.TryCreate(value, out PacketId id).Should().BeTrue();
        id.Value.Should().Be(value);
        PacketId.Parse(value).Value.Should().Be(value);
    }

    [Fact]
    public void PacketId_Zero_IsRejected()
    {
        PacketId.TryCreate(0, out _).Should().BeFalse();
        Action act = () => PacketId.Parse(0);
        act.Should().Throw<ArgumentOutOfRangeException>().WithMessage("*[MQTT-2.3.1-1]*");
    }

    [Theory]
    [InlineData("a", true)]
    [InlineData("sport/tennis", true)]
    [InlineData("/", true)]
    [InlineData("/finance", true)]
    [InlineData("$SYS/uptime", true)]
    [InlineData("", false)]
    [InlineData(null, false)]
    [InlineData("a/+", false)]
    [InlineData("a/#", false)]
    [InlineData("a\0b", false)]
    public void TopicName_TryCreate_EnforcesOasisRules(string? input, bool expectedValid)
    {
        bool ok = TopicName.TryCreate(input, out TopicName? name);
        ok.Should().Be(expectedValid);
        if (expectedValid)
        {
            name.Should().NotBeNull();
            name!.Value.Should().Be(input);
        }
        else
        {
            name.Should().BeNull();
        }
    }

    [Theory]
    [InlineData("#", true)]
    [InlineData("+", true)]
    [InlineData("+/+", true)]
    [InlineData("a/+/c", true)]
    [InlineData("a/#", true)]
    [InlineData("/#", true)]
    [InlineData("", false)]
    [InlineData(null, false)]
    [InlineData("a/#/b", false)]
    [InlineData("a/b#", false)]
    [InlineData("a+b", false)]
    [InlineData("a\0b", false)]
    public void TopicFilter_TryCreate_EnforcesOasisRules(string? input, bool expectedValid)
    {
        bool ok = TopicFilter.TryCreate(input, out TopicFilter? filter);
        ok.Should().Be(expectedValid);
        if (expectedValid)
        {
            filter.Should().NotBeNull();
            filter!.Value.Should().Be(input);
        }
        else
        {
            filter.Should().BeNull();
        }
    }

    [Fact]
    public void TopicFilter_And_TopicName_MatchIndependentRegexOracle_OverAll5460Strings()
    {
        char[] alphabet = ['a', '/', '+', '#'];
        Regex filterOracle = TopicFilterOracleRegex();
        Regex nameOracle = TopicNameOracleRegex();

        int count = 0;
        for (int len = 1; len <= 6; len++)
        {
            int total = 1;
            for (int i = 0; i < len; i++) total *= alphabet.Length;

            char[] buffer = new char[len];
            for (int n = 0; n < total; n++)
            {
                int v = n;
                for (int pos = len - 1; pos >= 0; pos--)
                {
                    buffer[pos] = alphabet[v % alphabet.Length];
                    v /= alphabet.Length;
                }

                string candidate = new(buffer);
                count++;

                TopicFilter.TryCreate(candidate, out _).Should().Be(
                    filterOracle.IsMatch(candidate),
                    $"TopicFilter oracle mismatch for '{candidate}'");

                TopicName.TryCreate(candidate, out _).Should().Be(
                    nameOracle.IsMatch(candidate),
                    $"TopicName oracle mismatch for '{candidate}'");
            }
        }

        count.Should().Be(5460);
    }

    [GeneratedRegex(@"^(?!$)(?:[^+#/]*|\+)?(?:/(?:[^+#/]*|\+))*(?:/#)?$|^#$")]
    private static partial Regex TopicFilterOracleRegex();

    [GeneratedRegex(@"^[^+#]+$")]
    private static partial Regex TopicNameOracleRegex();

    [Fact]
    public void TopicName_And_TopicFilter_ParseAndEquality_WorkCorrectly()
    {
        Action invalidName = () => TopicName.Parse("a/+");
        invalidName.Should().Throw<ArgumentException>();

        Action invalidFilter = () => TopicFilter.Parse("a/#/b");
        invalidFilter.Should().Throw<ArgumentException>();

        TopicName n1 = TopicName.Parse("sensors/temp");
        TopicName n2 = TopicName.Parse("sensors/temp");
        TopicName n3 = TopicName.Parse("sensors/humidity");

        n1.Equals((object)n2).Should().BeTrue();
        n1.Equals("sensors/temp").Should().BeFalse();
        (n1 == n2).Should().BeTrue();
        (n1 != n3).Should().BeTrue();
        n1.ToString().Should().Be("sensors/temp");

        TopicFilter f1 = TopicFilter.Parse("sensors/+");
        TopicFilter f2 = TopicFilter.Parse("sensors/+");
        TopicFilter f3 = TopicFilter.Parse("sensors/#");

        f1.Equals((object)f2).Should().BeTrue();
        f1.Equals("sensors/+").Should().BeFalse();
        (f1 == f2).Should().BeTrue();
        (f1 != f3).Should().BeTrue();
        f1.ToString().Should().Be("sensors/+");

        TopicFilter upperFilter = TopicFilter.Parse("A/b");
        TopicFilter lowerFilter = TopicFilter.Parse("a/b");
        upperFilter.Equals(lowerFilter).Should().BeFalse();
        (upperFilter == lowerFilter).Should().BeFalse();
        (upperFilter != lowerFilter).Should().BeTrue();
    }

    [Fact]
    public void TopicNameAndFilter_RejectOversizedUtf8AndUnpairedSurrogates()
    {
        string maxValid = new('a', ushort.MaxValue);
        TopicName.TryCreate(maxValid, out _).Should().BeTrue();
        TopicFilter.TryCreate(maxValid, out _).Should().BeTrue();

        string tooLongAscii = new('a', ushort.MaxValue + 1);
        TopicName.TryCreate(tooLongAscii, out _).Should().BeFalse();
        TopicFilter.TryCreate(tooLongAscii, out _).Should().BeFalse();

        // 21,846 3-byte UTF-8 characters = 65,538 bytes > 65,535.
        string tooLongMultibyte = new('\u2603', 21_846);
        TopicName.TryCreate(tooLongMultibyte, out _).Should().BeFalse();
        TopicFilter.TryCreate(tooLongMultibyte, out _).Should().BeFalse();

        TopicName.TryCreate("a\uD800", out _).Should().BeFalse();
        TopicFilter.TryCreate("a\uD800/+", out _).Should().BeFalse();
        TopicName.TryCreate("a\uDC00", out _).Should().BeFalse();
        TopicFilter.TryCreate("a/\uD83D\uDE00", out _).Should().BeTrue();
    }
}
