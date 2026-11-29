using System.Text.Json;

namespace Simulator.Protocols;

internal sealed record Subscription(string[] Pairs, JsonElement? RequestId = null);
