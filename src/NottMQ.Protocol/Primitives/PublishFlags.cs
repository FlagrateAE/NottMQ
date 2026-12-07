namespace NottMQ.Protocol.Primitives;

/// <summary>
/// Fixed header flag bits for PUBLISH packets (OASIS MQTT v3.1.1, section 3.3.1).
/// </summary>
[Flags]
internal enum PublishFlags : byte
{
    None = 0x00,
    Retain = 0x01,
    QoSMask = 0x06,
    Duplicate = 0x08
}
