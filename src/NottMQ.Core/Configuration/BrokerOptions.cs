using System.Net;

namespace NottMQ.Core.Configuration;

/// <summary>
/// Configuration options for the NottMQ broker.
/// </summary>
public sealed class BrokerOptions
{
    /// <summary>
    /// IP address to bind the TCP listener to. Defaults to <see cref="IPAddress.Any"/>.
    /// </summary>
    public IPAddress Host { get; set; } = IPAddress.Any;

    /// <summary>
    /// TCP port to listen on (0 selects an ephemeral port). Defaults to 1883.
    /// </summary>
    public int Port { get; set; } = 1883;

    /// <summary>
    /// Maximum allowed total size of a single MQTT control packet in bytes (fixed header + remaining length).
    /// Non-positive values disable the limit. Defaults to 1,048,576 bytes (1 MiB).
    /// </summary>
    public int MaxPacketSize { get; set; } = 1_048_576;

    /// <summary>
    /// Multiplier applied to the client's KeepAlive interval (in seconds) before closing an idle connection.
    /// Defaults to 1.5 per OASIS MQTT v3.1.1 section 3.1.2.10.
    /// </summary>
    public double KeepAliveMultiplier { get; set; } = 1.5;

    /// <summary>
    /// Maximum time allowed after TCP connect for the client to send a valid CONNECT packet.
    /// Defaults to 10 seconds.
    /// </summary>
    public TimeSpan ConnectTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Interval at which the keep-alive watchdog checks whether a connected session has expired.
    /// Defaults to 250 milliseconds.
    /// </summary>
    public TimeSpan KeepAliveCheckInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// Time to wait for a PUBACK before retransmitting an unacknowledged QoS 1 PUBLISH packet.
    /// Non-positive values disable background retransmission. Defaults to 5 seconds.
    /// </summary>
    public TimeSpan QoS1RetryInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Interval at which the connection checks for due QoS 1 retransmissions.
    /// Defaults to 250 milliseconds.
    /// </summary>
    public TimeSpan QoS1RetryCheckInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// Maximum number of QoS 1 retransmission attempts before dropping an unacknowledged message.
    /// Defaults to 3.
    /// </summary>
    public int QoS1MaxRetries { get; set; } = 3;

    /// <summary>
    /// Maximum estimated bytes queued for outbound transmission on a single connection before
    /// QoS 0 PUBLISH packets are dropped, redundant QoS 1 retries are skipped, and non-duplicate
    /// QoS 1 overflow disconnects the slow subscriber. Non-positive values disable the byte cap. Defaults to 16 MiB.
    /// </summary>
    public int MaxOutboundQueueBytes { get; set; } = 16 * 1024 * 1024;

    /// <summary>
    /// Maximum number of QoS 1 PUBLISH messages queued while a CleanSession = 0 client is offline.
    /// Non-positive values disable the message-count cap. Defaults to 1,000.
    /// </summary>
    public int MaxOfflineQueueMessages { get; set; } = 1_000;

    /// <summary>
    /// Maximum estimated payload bytes queued while a CleanSession = 0 client is offline.
    /// Non-positive values disable the byte cap. Defaults to 16 MiB.
    /// </summary>
    public int MaxOfflineQueueBytes { get; set; } = 16 * 1024 * 1024;

    /// <summary>
    /// Duration an offline CleanSession = 0 session is retained before expiration.
    /// <see cref="TimeSpan.Zero"/> or negative values keep offline sessions indefinitely in memory.
    /// </summary>
    public TimeSpan OfflineSessionExpiry { get; set; } = TimeSpan.Zero;

    /// <summary>
    /// Maximum number of retained messages stored in memory across all topics.
    /// Non-positive values disable the message-count cap. Defaults to 10,000.
    /// </summary>
    public int MaxRetainedMessages { get; set; } = 10_000;

    /// <summary>
    /// Maximum estimated payload bytes stored across all retained messages in memory.
    /// Non-positive values disable the byte cap. Defaults to 16 MiB.
    /// </summary>
    public int MaxRetainedBytes { get; set; } = 16 * 1024 * 1024;

    /// <summary>
    /// Maximum number of slash-separated levels permitted in a SUBSCRIBE topic filter.
    /// Filters exceeding this depth receive SUBACK Failure (0x80). Non-positive values disable the limit. Defaults to 200.
    /// </summary>
    public int MaxTopicFilterLevels { get; set; } = 200;

    /// <summary>
    /// Maximum number of distinct active topic filters a single session may hold simultaneously.
    /// Additional filters receive SUBACK Failure (0x80). Non-positive values disable the limit. Defaults to 1,000.
    /// </summary>
    public int MaxSubscriptionsPerClient { get; set; } = 1_000;
}
