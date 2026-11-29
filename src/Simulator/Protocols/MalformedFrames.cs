namespace Simulator.Protocols;

/// <summary>
/// Broken messages for the <c>malformed</c> fault. They cycle through: truncated JSON, a garbled frame (bytes that are not
/// valid UTF-8) and valid JSON that violates the protocol's schema.
/// </summary>
internal static class MalformedFrames
{
    private static readonly Frame BrokenJson = new("{\"trade\":"u8.ToArray());

    // Sent as a binary frame on purpose: .NET's WebSocket validates text frames itself and fails the whole connection
    // (1007) on invalid UTF-8, so only a binary frame reaches the application as a garbled message it can quarantine.
    // 0xFF never occurs in UTF-8 and 0xC3 0x28 is an invalid sequence.
    private static readonly Frame GarbledBytes = new([0x7B, 0x22, 0x78, 0x22, 0x3A, 0x22, 0xFF, 0xFE, 0xC3, 0x28, 0x22, 0x7D], IsBinary: true);

    public static IReadOnlyList<Frame> Create(IProviderProtocol protocol, int count)
    {
        var frames = new List<Frame>(count);
        for (var i = 0; i < count; i++)
        {
            frames.Add((i % 3) switch
            {
                0 => BrokenJson,
                1 => GarbledBytes,
                _ => protocol.SchemaViolation,
            });
        }

        return frames;
    }
}
