using System.Runtime.CompilerServices;
using NottMQ.Core.Routing;
using NottMQ.Server.Network;

namespace NottMQ.Tests.Integration;

internal static class TestModuleInitializer
{
    [ModuleInitializer]
    internal static void Initialize()
    {
        TopicTrie.EnableInvariantChecks = true;
        TcpClientConnection.EnableCloseInvariantChecks = true;
    }
}
