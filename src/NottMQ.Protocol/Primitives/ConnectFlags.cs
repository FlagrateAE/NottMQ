namespace NottMQ.Protocol.Primitives;

/// <summary>
/// Bit flags in the CONNECT variable header (OASIS MQTT v3.1.1, section 3.1.2.3).
/// </summary>
[Flags]
internal enum ConnectFlags : byte
{
    None = 0x00,
    Reserved = 0x01,
    CleanSession = 0x02,
    WillFlag = 0x04,
    WillQoSMask = 0x18,
    WillRetain = 0x20,
    PasswordFlag = 0x40,
    UserNameFlag = 0x80
}
