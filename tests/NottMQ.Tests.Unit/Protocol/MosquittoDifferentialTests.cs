using System.Buffers;
using FluentAssertions;
using NottMQ.Core.Routing;
using NottMQ.Core.Sessions;
using NottMQ.Protocol.Codecs;
using NottMQ.Protocol.Exceptions;
using NottMQ.Protocol.Packets;
using NottMQ.Tests.Unit.Core;

namespace NottMQ.Tests.Unit.Protocol;

/// <summary>
/// Differential wire-level tests comparing NottMQ's decoded-and-handled replies
/// against saved reference replies recorded from Mosquitto 2.1.2 for identical byte sequences.
/// </summary>
public class MosquittoDifferentialTests
{
    public static TheoryData<string, byte[][], byte[], bool> MosquittoReferenceVectors => new()
    {
        {
            "CONNECT CleanSession=1 accepted",
            [[0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'1']],
            [0x20, 0x02, 0x00, 0x00],
            false
        },
        {
            "CONNECT unacceptable protocol level 3",
            [[0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x03, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'1']],
            [0x20, 0x02, 0x00, 0x01],
            true
        },
        {
            "CONNECT empty ClientId with CleanSession=0 rejected",
            [[0x10, 0x0C, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x00, 0x00, 0x3C, 0x00, 0x00]],
            [0x20, 0x02, 0x00, 0x02],
            true
        },
        {
            "CONNECT then PINGREQ returns CONNACK and PINGRESP",
            [
                [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'2'],
                [0xC0, 0x00]
            ],
            [0x20, 0x02, 0x00, 0x00, 0xD0, 0x00],
            false
        },
        {
            "CONNECT then SUBSCRIBE QoS 0 and QoS 1 returns SUBACK",
            [
                [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'3'],
                [0x82, 0x0A, 0x00, 0x01, 0x00, 0x01, (byte)'a', 0x00, 0x00, 0x01, (byte)'b', 0x01]
            ],
            [0x20, 0x02, 0x00, 0x00, 0x90, 0x04, 0x00, 0x01, 0x00, 0x01],
            false
        },
        {
            "CONNECT then UNSUBSCRIBE returns UNSUBACK",
            [
                [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'4'],
                [0xA2, 0x05, 0x00, 0x02, 0x00, 0x01, (byte)'a']
            ],
            [0x20, 0x02, 0x00, 0x00, 0xB0, 0x02, 0x00, 0x02],
            false
        },
        {
            "CONNECT then PUBLISH QoS 1 returns PUBACK",
            [
                [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'5'],
                [0x32, 0x07, 0x00, 0x01, (byte)'t', 0x00, 0x07, (byte)'o', (byte)'k']
            ],
            [0x20, 0x02, 0x00, 0x00, 0x40, 0x02, 0x00, 0x07],
            false
        },
        {
            "CONNECT then DISCONNECT closes cleanly with CONNACK only",
            [
                [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'6'],
                [0xE0, 0x00]
            ],
            [0x20, 0x02, 0x00, 0x00],
            true
        },
        {
            "PINGREQ before CONNECT closes without reply",
            [[0xC0, 0x00]],
            [],
            true
        },
        {
            "Duplicate CONNECT closes without second CONNACK",
            [
                [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'7'],
                [0x10, 0x0E, 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x02, (byte)'c', (byte)'7']
            ],
            [0x20, 0x02, 0x00, 0x00],
            true
        }
    };

    [Theory]
    [MemberData(nameof(MosquittoReferenceVectors))]
    public async Task BrokerPipeline_MatchesMosquittoReferenceWireReplies(
        string scenario,
        byte[][] inboundFrames,
        byte[] expectedWireReply,
        bool expectClosed)
    {
        var sessions = new SessionManager();
        using var trie = new TopicTrie();
        using var retained = new RetainedMessageStore();
        var conn = new FakeClientConnection();
        using var handler = new MqttConnectionHandler(conn, sessions, trie, retainedStore: retained);

        foreach (byte[] frame in inboundFrames)
        {
            var seq = new ReadOnlySequence<byte>(frame);
            try
            {
                if (MqttDecoder.TryDecode(ref seq, out MqttPacket? packet))
                {
                    await handler.HandlePacketAsync(packet);
                }
            }
            catch (MqttProtocolException)
            {
                await handler.CloseAsync("Protocol error");
                break;
            }
        }

        var wireWriter = new ArrayBufferWriter<byte>();
        foreach (MqttPacket sent in conn.SentPackets)
        {
            MqttEncoder.Encode(sent, wireWriter);
        }

        wireWriter.WrittenSpan.ToArray().Should().Equal(expectedWireReply, $"scenario '{scenario}' must match Mosquitto wire bytes");
        handler.IsClosed.Should().Be(expectClosed, $"scenario '{scenario}' close state must match Mosquitto");
    }
}
