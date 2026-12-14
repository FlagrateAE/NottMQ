using System.Buffers;
using System.Globalization;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using NottMQ.Core.Abstractions;
using NottMQ.Core.Configuration;
using NottMQ.Core.Routing;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Codecs;
using NottMQ.Protocol.Exceptions;
using NottMQ.Protocol.Packets;
using NottMQ.Protocol.Primitives;

namespace NottMQ.Server.Network;

/// <summary>
/// Manages a single TCP client connection using <see cref="System.IO.Pipelines"/>.
/// </summary>
public sealed class TcpClientConnection : IClientConnection
{
    private readonly record struct QueuedOutboundPacket(MqttPacket Packet, int EstimatedBytes);

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private readonly TcpClient _tcpClient;
    private readonly NetworkStream _stream;
    private readonly PipeReader _pipeReader;
    private readonly PipeWriter _pipeWriter;
    private readonly BrokerOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly Action<string>? _messageLogger;
    private readonly MqttConnectionHandler _handler;
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly CancellationTokenSource _connectionCts = new();
    private readonly Channel<QueuedOutboundPacket> _outboundChannel = Channel.CreateUnbounded<QueuedOutboundPacket>(
        new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

    private Task? _outboundWriterTask;
    private long _queuedOutboundBytes;
    private int _closed;

    internal static bool EnableCloseInvariantChecks { get; set; }

    public TcpClientConnection(
        TcpClient tcpClient,
        SessionManager sessionManager,
        TopicTrie topicTrie,
        BrokerOptions options,
        RetainedMessageStore? retainedStore = null,
        TimeProvider? timeProvider = null,
        Action<string>? messageLogger = null)
    {
        ArgumentNullException.ThrowIfNull(tcpClient);
        ArgumentNullException.ThrowIfNull(sessionManager);
        ArgumentNullException.ThrowIfNull(topicTrie);
        ArgumentNullException.ThrowIfNull(options);

        _tcpClient = tcpClient;
        _options = options;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _messageLogger = messageLogger;
        ConnectionId = Guid.NewGuid().ToString("N");

        _stream = tcpClient.GetStream();
        _pipeReader = PipeReader.Create(_stream);
        _pipeWriter = PipeWriter.Create(_stream);
        _handler = new MqttConnectionHandler(this, sessionManager, topicTrie, options, retainedStore);
    }

    public string ConnectionId { get; }

    public async Task RunAsync(CancellationToken brokerShutdownToken = default)
    {
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
            brokerShutdownToken,
            _connectionCts.Token);

        using var connectTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(linkedCts.Token);
        Task? connectTimeoutTask = _options.ConnectTimeout > TimeSpan.Zero
            ? EnforceConnectTimeoutAsync(connectTimeoutCts.Token)
            : null;
        Task? watchdogTask = null;
        Task? retryTask = null;
        _outboundWriterTask = RunOutboundWriterAsync(linkedCts.Token);

        try
        {
            while (!linkedCts.Token.IsCancellationRequested)
            {
                ReadResult result = await _pipeReader.ReadAsync(linkedCts.Token).ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;

                SequencePosition consumed = buffer.Start;
                SequencePosition examined = buffer.End;
                int? maxPacketSize = _options.MaxPacketSize > 0 ? _options.MaxPacketSize : null;

                while (MqttDecoder.TryDecode(
                           buffer,
                           out MqttPacket? packet,
                           out SequencePosition packetConsumed,
                           out _,
                           maxPacketSize))
                {
                    consumed = packetConsumed;
                    buffer = buffer.Slice(packetConsumed);

                    if (packet is not null)
                    {
                        bool hadSession = _handler.Session is not null;
                        string? clientIdBefore = _handler.Session?.ClientId;
                        await _handler.HandlePacketAsync(packet, linkedCts.Token).ConfigureAwait(false);

                        if (_messageLogger is not null)
                        {
                            LogInboundPacket(packet, _handler.Session?.ClientId ?? clientIdBefore);
                        }

                        if (!hadSession && _handler.Session is not null)
                        {
                            await connectTimeoutCts.CancelAsync().ConfigureAwait(false);

                            if (_handler.Session.KeepAliveSeconds > 0)
                            {
                                watchdogTask = RunKeepAliveWatchdogAsync(_handler.Session, linkedCts.Token);
                            }

                            if (_options.QoS1RetryInterval > TimeSpan.Zero)
                            {
                                retryTask = RunQoS1RetryLoopAsync(linkedCts.Token);
                            }
                        }
                    }

                    if (_handler.IsClosed)
                    {
                        examined = consumed;
                        break;
                    }
                }

                _pipeReader.AdvanceTo(consumed, examined);

                if (result.IsCompleted || _handler.IsClosed)
                {
                    break;
                }
            }
        }
        catch (MqttProtocolException)
        {
            await _handler.CloseAsync("Protocol error", CancellationToken.None).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Normal connection close or broker shutdown.
        }
        catch (IOException)
        {
            // Underlying network stream closed or reset.
        }
        catch (SocketException)
        {
            // Underlying socket error.
        }
        catch (ObjectDisposedException)
        {
            // Connection disposed during shutdown.
        }
        catch (InvalidOperationException)
        {
            await _handler.CloseAsync("Invalid session state", CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            await _handler.CloseAsync("Connection terminated", CancellationToken.None).ConfigureAwait(false);

            await connectTimeoutCts.CancelAsync().ConfigureAwait(false);
            if (connectTimeoutTask is not null)
            {
                try { await connectTimeoutTask.ConfigureAwait(false); }
                catch (OperationCanceledException) { }
            }

            if (watchdogTask is not null)
            {
                try { await watchdogTask.ConfigureAwait(false); }
                catch (OperationCanceledException) { }
            }

            if (retryTask is not null)
            {
                try { await retryTask.ConfigureAwait(false); }
                catch (OperationCanceledException) { }
            }

            if (_outboundWriterTask is not null)
            {
                try { await _outboundWriterTask.ConfigureAwait(false); }
                catch (OperationCanceledException) { }
            }

            ClientSession? disconnectedSession = _handler.Session;
            await _handler.OnDisconnectedAsync().ConfigureAwait(false);
            if (_messageLogger is not null && disconnectedSession is not null && !disconnectedSession.IsCleanDisconnect)
            {
                string ts = _timeProvider.GetLocalNow().ToString("HH:mm:ss", CultureInfo.InvariantCulture);
                _messageLogger($"[{ts}] DISCONNECT  client='{disconnectedSession.ClientId}' (unexpected)");
            }

            _handler.Dispose();
            await _pipeReader.CompleteAsync().ConfigureAwait(false);

            await _writeLock.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                try
                {
                    await _pipeWriter.CompleteAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException)
                {
                    // Underlying stream may already be closed or disposed when buffered data remains.
                }

                _tcpClient.Dispose();
                _connectionCts.Dispose();
            }
            finally
            {
                _writeLock.Release();
                _writeLock.Dispose();
            }
        }
    }

    public ValueTask SendAsync(MqttPacket packet, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);

        if (Volatile.Read(ref _closed) == 1)
        {
            return ValueTask.CompletedTask;
        }

        int estimatedBytes = EstimatePacketBytes(packet);
        if (_options.MaxOutboundQueueBytes > 0 &&
            packet is PublishPacket publish &&
            Volatile.Read(ref _queuedOutboundBytes) + estimatedBytes > _options.MaxOutboundQueueBytes)
        {
            if (publish.QualityOfService == MqttQoS.AtMostOnce || publish.Duplicate)
            {
                return ValueTask.CompletedTask;
            }

            _ = CloseOnOutboundOverflowAsync();
            return ValueTask.CompletedTask;
        }

        Interlocked.Add(ref _queuedOutboundBytes, estimatedBytes);
        if (!_outboundChannel.Writer.TryWrite(new QueuedOutboundPacket(packet, estimatedBytes)))
        {
            Interlocked.Add(ref _queuedOutboundBytes, -estimatedBytes);
        }

        return ValueTask.CompletedTask;
    }

    public async ValueTask CloseAsync(string reason, CancellationToken cancellationToken = default)
    {
        if (EnableCloseInvariantChecks &&
            !_handler.IsClosed &&
            !string.Equals(reason, "Disposed", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"TcpClientConnection.CloseAsync('{reason}') called before MqttConnectionHandler was closed.");
        }

        if (Interlocked.Exchange(ref _closed, 1) == 1)
        {
            return;
        }

        _outboundChannel.Writer.TryComplete();

        try
        {
            _connectionCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }

        if (_outboundWriterTask is { IsCompleted: false } writerTask &&
            !string.Equals(reason, "Write failed", StringComparison.Ordinal) &&
            !string.Equals(reason, "Outbound queue limit exceeded", StringComparison.Ordinal))
        {
            await Task.WhenAny(writerTask, Task.Delay(250, CancellationToken.None)).ConfigureAwait(false);
        }

        try
        {
            _tcpClient.Client?.Shutdown(SocketShutdown.Both);
        }
        catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
        {
        }

        _tcpClient.Close();
    }

    private async Task CloseOnOutboundOverflowAsync()
    {
        try
        {
            await _handler.CloseAsync("Outbound queue limit exceeded", CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Best-effort close on outbound queue overflow.
        }
    }

    private static int EstimatePacketBytes(MqttPacket packet) => packet switch
    {
        PublishPacket publish => 64 + publish.Topic.Value.Length + publish.Payload.Length,
        _ => 64
    };

    private async Task RunOutboundWriterAsync(CancellationToken connectionToken)
    {
        try
        {
            await foreach (QueuedOutboundPacket item in _outboundChannel.Reader
                .ReadAllAsync(CancellationToken.None)
                .ConfigureAwait(false))
            {
                Interlocked.Add(ref _queuedOutboundBytes, -item.EstimatedBytes);

                try
                {
                    await _writeLock.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch (ObjectDisposedException)
                {
                    break;
                }

                try
                {
                    if (_tcpClient.Client is null)
                    {
                        break;
                    }

                    MqttEncoder.Encode(item.Packet, _pipeWriter);

                    using CancellationTokenSource? drainCts = connectionToken.IsCancellationRequested
                        ? new CancellationTokenSource(TimeSpan.FromMilliseconds(250))
                        : null;
                    CancellationToken flushToken = drainCts?.Token ?? connectionToken;

                    await _pipeWriter.FlushAsync(flushToken).ConfigureAwait(false);
                }
                finally
                {
                    try
                    {
                        _writeLock.Release();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }
            }
        }
        catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException or OperationCanceledException)
        {
            await _handler.CloseAsync("Write failed", CancellationToken.None).ConfigureAwait(false);
        }
    }

    public ValueTask DisposeAsync() => CloseAsync("Disposed");

    private async Task EnforceConnectTimeoutAsync(CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(_options.ConnectTimeout, cancellationToken).ConfigureAwait(false);

            if (_handler.Session is null)
            {
                await _handler.CloseAsync("Connect timeout", CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task RunKeepAliveWatchdogAsync(ClientSession session, CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(_options.KeepAliveCheckInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                if (session.HasKeepAliveExpired(_timeProvider.GetUtcNow().UtcDateTime, _options.KeepAliveMultiplier))
                {
                    await _handler.CloseAsync("KeepAlive timeout", CancellationToken.None).ConfigureAwait(false);
                    break;
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task RunQoS1RetryLoopAsync(CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(_options.QoS1RetryCheckInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                await _handler.ResendDueQoS1Async(
                    _timeProvider.GetUtcNow().UtcDateTime,
                    _options.QoS1RetryInterval,
                    _options.QoS1MaxRetries,
                    cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private void LogInboundPacket(MqttPacket packet, string? clientId)
    {
        string ts = _timeProvider.GetLocalNow().ToString("HH:mm:ss", CultureInfo.InvariantCulture);
        string? line = packet switch
        {
            ConnectPacket connect => _handler.Session is not null
                ? $"[{ts}] CONNECT     client='{clientId ?? connect.ClientId}' cleanSession={(connect.CleanSession ? "true" : "false")} keepAlive={connect.KeepAliveSeconds}s"
                : $"[{ts}] CONNECT     client='{connect.ClientId}' (rejected)",
            PublishPacket publish =>
                $"[{ts}] PUBLISH     client='{clientId}' topic='{publish.Topic.Value}' qos={(int)publish.QualityOfService} retain={(publish.Retain ? "true" : "false")} payload={FormatPayload(publish.Payload)}",
            SubscribePacket subscribe =>
                $"[{ts}] SUBSCRIBE   client='{clientId}' filters=[{string.Join(", ", subscribe.Subscriptions.Select(s => $"'{s.TopicFilter.Value}' (QoS {(int)s.RequestedQoS})"))}]",
            UnsubscribePacket unsubscribe =>
                $"[{ts}] UNSUBSCRIBE client='{clientId}' filters=[{string.Join(", ", unsubscribe.Filters.Select(f => $"'{f.Value}'"))}]",
            DisconnectPacket =>
                $"[{ts}] DISCONNECT  client='{clientId}'",
            _ => null
        };

        if (line is not null)
        {
            _messageLogger!(line);
        }
    }

    private static string FormatPayload(ReadOnlyMemory<byte> payload)
    {
        if (payload.IsEmpty)
        {
            return "(empty)";
        }

        ReadOnlySpan<byte> span = payload.Span;
        if (TryFormatAsPrintableText(span, out string? text))
        {
            return $"\"{text}\" ({span.Length}B)";
        }

        const int maxBytesToShow = 16;
        int count = Math.Min(span.Length, maxBytesToShow);
        var dec = new StringBuilder(count * 5);
        var hex = new StringBuilder(count * 3);
        for (int i = 0; i < count; i++)
        {
            if (i > 0)
            {
                dec.Append(", ");
                hex.Append(' ');
            }

            dec.Append(span[i].ToString(CultureInfo.InvariantCulture));
            hex.Append(span[i].ToString("X2", CultureInfo.InvariantCulture));
        }

        string suffix = span.Length > maxBytesToShow ? ", ..." : string.Empty;
        string hexSuffix = span.Length > maxBytesToShow ? " ..." : string.Empty;
        return $"[{dec}{suffix}] ({hex}{hexSuffix}, {span.Length}B)";
    }

    private static bool TryFormatAsPrintableText(ReadOnlySpan<byte> span, out string? text)
    {
        text = null;
        if (span.Length > 256)
        {
            return false;
        }

        string decoded;
        try
        {
            decoded = StrictUtf8.GetString(span);
        }
        catch (DecoderFallbackException)
        {
            return false;
        }

        foreach (char c in decoded)
        {
            if (char.IsControl(c) && c is not '\t' and not '\r' and not '\n')
            {
                return false;
            }
        }

        text = decoded.Length > 64 ? string.Concat(decoded.AsSpan(0, 64), "...") : decoded;
        return true;
    }
}
