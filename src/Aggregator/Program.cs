using Aggregator;

await using var application = TickAggregatorApp.Build(args);
await application.RunAsync();

public partial class Program;
