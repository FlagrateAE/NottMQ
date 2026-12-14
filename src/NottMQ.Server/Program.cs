using System.Diagnostics.CodeAnalysis;
using NottMQ.Core.Configuration;
using NottMQ.Server;

int port = 1883;
if (int.TryParse(Environment.GetEnvironmentVariable("NOTTMQ_PORT"), out int envPort))
{
    port = envPort;
}

bool logMessages = false;

for (int i = 0; i < args.Length; i++)
{
    string arg = args[i];
    switch (arg)
    {
        case "--log-messages":
        case "-l":
            logMessages = true;
            break;

        case "--port":
        case "-p":
            if (i + 1 >= args.Length || !int.TryParse(args[++i], out int parsedPort) || parsedPort is < 0 or > 65535)
            {
                Console.Error.WriteLine("Invalid value for --port. Expected an integer between 0 and 65535.");
                return 1;
            }
            port = parsedPort;
            break;

        case "--help":
        case "-h":
            Console.WriteLine("NottMQ MQTT v3.1.1 Broker");
            Console.WriteLine("Usage: NottMQ.Server [port] [options]");
            Console.WriteLine("Options:");
            Console.WriteLine("  -p, --port <port>     TCP port to listen on (default: 1883, or NOTTMQ_PORT env var)");
            Console.WriteLine("  -l, --log-messages    Log incoming MQTT control packets and PUBLISH payloads to stdout");
            Console.WriteLine("  -h, --help            Show this help message");
            return 0;

        default:
            if (int.TryParse(arg, out int positionalPort) && positionalPort is >= 0 and <= 65535)
            {
                port = positionalPort;
            }
            else
            {
                Console.Error.WriteLine($"Unknown argument: '{arg}'. Use --help for usage.");
                return 1;
            }
            break;
    }
}

var options = new BrokerOptions { Port = port };
Action<string>? messageLogger = logMessages ? Console.WriteLine : null;
await using var broker = new NottMQBroker(options, messageLogger: messageLogger);
using var shutdownCts = new CancellationTokenSource();

Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    shutdownCts.Cancel();
};

await broker.StartAsync(shutdownCts.Token);
string loggingStatus = logMessages ? " (message logging: ON)" : string.Empty;
Console.WriteLine($"NottMQ MQTT Broker 🐈‍⬛\nListening on {options.Host}:{broker.Port}{loggingStatus}");

try
{
    await Task.Delay(Timeout.Infinite, shutdownCts.Token);
}
catch (OperationCanceledException)
{
}

await broker.StopAsync();
return 0;

[ExcludeFromCodeCoverage]
internal partial class Program;