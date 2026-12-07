using System.Runtime.CompilerServices;
using NottMQ.Core.Routing;

namespace NottMQ.Tests.Stress;

internal static class TestModuleInitializer
{
    [ModuleInitializer]
    internal static void Initialize()
    {
        TopicTrie.EnableInvariantChecks = true;
    }
}
