using System.Threading.Channels;
using Aggregator.Integrations.Core.Messages;

namespace Aggregator.Integrations.Core.History;

/// <summary>Runs the reconnect loop. Live items are buffered until consumed. A disconnect callback runs
/// after the previous live buffer drains. BeforeSubscribe also runs on an overlapping socket rotation.</summary>
public delegate Task HistorySubscription(Func<Task> beforeSubscribe, Func<Task> disconnected,
    Func<ChannelReader<ParsedItem>, Task> consume);
