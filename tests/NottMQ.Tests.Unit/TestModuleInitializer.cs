using System.Runtime.CompilerServices;
using NottMQ.Core.Routing;

namespace NottMQ.Tests.Unit;

internal static class TestModuleInitializer
{
    [ModuleInitializer]
    internal static void Initialize()
    {
        TopicTrie.EnableInvariantChecks = true;
    }
}
