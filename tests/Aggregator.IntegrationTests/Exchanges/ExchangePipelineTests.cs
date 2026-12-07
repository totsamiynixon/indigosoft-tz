using System.Net.Http.Json;
using Aggregator.IntegrationTests.Coordination;
using Aggregator.IntegrationTests.Infrastructure;
using Aggregator.Modules.Ticks.Contracts.Queries;
using Aggregator.Modules.Ticks.Contracts.Recovery;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Simulator;
using Xunit;

namespace Aggregator.IntegrationTests.Exchanges;

[Collection(PostgresCollection.Name)]
public sealed class ExchangePipelineTests(PostgresFixture postgres)
{
    [Fact]
    public async Task Three_live_simulators_reach_Postgres_and_Deribit_catches_up_after_WS_and_REST_outages()
    {
        await postgres.ResetAsync();
        var directory = Directory.CreateTempSubdirectory("ticks-live-");
        try
        {
            await using var alpha = Simulator("alpha");
            await using var deribit = Simulator("deribit");
            await using var gamma = Simulator("gamma");
            try
            {
                await Task.WhenAll(alpha.StartAsync(), deribit.StartAsync(), gamma.StartAsync());
                var config = new Dictionary<string, string?> {
                    ["urls"] = "http://127.0.0.1:0", ["contentRoot"] = directory.FullName,
                    ["Logging:LogLevel:Default"] = "Warning",
                    ["ConnectionStrings:Ticks"] = postgres.ConnectionString,
                    ["Ingestion:Writing:DiskBufferDirectory"] = Path.Combine(directory.FullName, "queue"),
                    ["Ingestion:Writing:MaxBatchDelay"] = "00:00:00.050",
                    ["Ingestion:Reading:HistoryFallbackDelay"] = "00:00:00.100",
                    ["Ingestion:Reading:HistoryPollInterval"] = "00:00:00.100"
                };
                const string source = "deribit-btc-perpetual";
                Add(0, alpha, "alpha", "alpha", "BTCUSDT", "/ws");
                Add(1, deribit, source, "deribit", "BTC-PERPETUAL", "/ws/api/v2");
                Add(2, gamma, "gamma", "gamma", "XBT/USD", "/");
                await using var host = TickAggregatorApp.Build(config.Select(entry => $"--{entry.Key}={entry.Value}").ToArray());
                await host.StartAsync();
                try
                {
                    var queries = host.Services.GetRequiredService<ITickQueries>();
                    foreach (var id in new[] { "alpha", source, "gamma" })
                        await Eventually.HoldsAsync(async () => (await queries.ExecuteAsync(new SearchTicksQuery(id, Limit: 1))).Items.Count == 1, id);
                    using var api = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
                    Assert.Equal(System.Net.HttpStatusCode.OK, (await api.GetAsync("/health")).StatusCode);
                    Assert.Equal(System.Net.HttpStatusCode.OK, (await api.GetAsync("/ready")).StatusCode);
                    Assert.Equal(System.Net.HttpStatusCode.BadRequest, (await api.GetAsync("/ticks?after=invalid!")).StatusCode);
                    var page = await api.GetFromJsonAsync<TickPage>("/ticks?providerId=alpha&ticker=btcusdt&limit=1");
                    var trade = Assert.Single(page!.Items);
                    Assert.Equal("BTCUSDT", trade.Ticker);

                    var start = await Position();
                    using var http = new HttpClient { BaseAddress = new Uri(deribit.Urls.Single()) };
                    var outageStarted = System.Diagnostics.Stopwatch.StartNew();
                    (await http.PostAsJsonAsync("/faults/unavailable", new { seconds = 10 })).EnsureSuccessStatusCode();
                    (await http.PostAsJsonAsync("/faults/history", new { status = 503, seconds = 1 })).EnsureSuccessStatusCode();
                    (await http.PostAsJsonAsync("/faults/disconnect", new { })).EnsureSuccessStatusCode();

                    var disconnectedAt = DateTimeOffset.UtcNow;
                    foreach (var id in new[] { "alpha", "gamma" })
                    {
                        await Eventually.HoldsAsync(async () => (await queries.ExecuteAsync(
                            new SearchTicksQuery(id, FromUtc: disconnectedAt, Limit: 1))).Items.Count == 1,
                            $"{id} commits a trade generated during the Deribit WS outage", TimeSpan.FromSeconds(5));
                    }
                    Assert.True(outageStarted.Elapsed < TimeSpan.FromSeconds(10), "Both sources advanced before Deribit could reconnect");

                    await Eventually.HoldsAsync(async () => (await Position()).Confirmed >= start.Confirmed + 60,
                        "a contiguous Deribit prefix including trades published during the disconnect");
                    var after = await Position();
                    Assert.Equal(start.CollectionStart, after.CollectionStart);
                    Assert.DoesNotContain(after.Missing, gap => gap.First <= after.Confirmed);
                    Task<TradeRecoveryPosition> Position() => queries.ExecuteAsync(new GetTradeRecoveryPositionQuery(source));
                }
                finally { await host.StopAsync(); }

                void Add(int i, WebApplication sim, string id, string type, string pair, string path)
                {
                    var address = new Uri(sim.Urls.Single());
                    var key = $"Providers:{i}";
                    config[key + ":Id"] = id;
                    config[key + ":Type"] = type;
                    config[key + ":Instruments:0"] = pair;
                    config[key + ":WebSocketUrl"] = new UriBuilder(address) { Scheme = "ws", Path = path }.Uri.ToString();
                    config[key + ":RestUrl"] = address.ToString();
                }
            }
            finally
            {
                await Task.WhenAll(alpha.StopAsync(), deribit.StopAsync(), gamma.StopAsync());
            }
        }
        finally { directory.Delete(true); }

        WebApplication Simulator(string type) => SimulatorApp.Build([
            "--Provider:Type=" + type, "--StateDirectory=" + Path.Combine(directory.FullName, type),
            "--urls=http://127.0.0.1:0", "--Rate=40", "--Seed=42", "--MaxConnectionLifetime=00:10:00",
            "--BlockPublicationDelay=00:00:00.500", "--Logging:LogLevel:Default=Warning"]);
    }
}
