using System.Net;
using AwesomeAssertions;
using Simulator.Tests.Infrastructure;

namespace Simulator.Tests;

public class HandshakeTests
{
    [Theory]
    [InlineData("alpha")]
    [InlineData("deribit")]
    [InlineData("gamma")]
    public async Task Unavailable_fault_refuses_handshakes_with_the_configured_status_until_reset(string type)
    {
        await using var sim = new SimulatorHarness(type);

        (await sim.PostAsync("/faults/unavailable", """{"seconds":10,"status":503}""")).EnsureSuccessStatusCode();
        (await sim.HandshakeAsync()).StatusCode.Should().Be(HttpStatusCode.ServiceUnavailable);

        (await sim.PostAsync("/faults/reset")).EnsureSuccessStatusCode();
        (await sim.HandshakeAsync()).StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Unavailable_fault_expires_with_the_clock()
    {
        await using var sim = new SimulatorHarness("deribit");
        await sim.PostAsync("/faults/unavailable", """{"seconds":10,"status":500}""");

        sim.Time.Advance(TimeSpan.FromSeconds(9));
        (await sim.HandshakeAsync()).StatusCode.Should().Be(HttpStatusCode.InternalServerError);

        sim.Time.Advance(TimeSpan.FromSeconds(2));
        (await sim.HandshakeAsync()).StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Rate_limit_fault_answers_429_with_retry_after()
    {
        await using var sim = new SimulatorHarness("alpha");
        await sim.PostAsync("/faults/rate-limit", """{"seconds":10,"retryAfterSeconds":7}""");

        var response = await sim.HandshakeAsync();

        response.StatusCode.Should().Be(HttpStatusCode.TooManyRequests);
        response.Headers.RetryAfter!.Delta.Should().Be(TimeSpan.FromSeconds(7));
    }

    [Fact]
    public async Task Refused_handshake_does_not_open_a_session()
    {
        await using var sim = new SimulatorHarness("alpha");
        await sim.PostAsync("/faults/unavailable", """{"seconds":10}""");

        var connect = async () => await sim.ConnectAsync();

        await connect.Should().ThrowAsync<InvalidOperationException>();
    }

    [Theory]
    [InlineData("/faults/stall", """{"seconds":-1}""")]
    [InlineData("/faults/duplicates", """{"rate":2,"seconds":5}""")]
    [InlineData("/faults/unavailable", """{"seconds":5,"status":200}""")]
    [InlineData("/faults/disconnect", """{"mode":"explode"}""")]
    [InlineData("/faults/malformed", """{"count":0}""")]
    public async Task Invalid_fault_bodies_are_rejected(string path, string body)
    {
        await using var sim = new SimulatorHarness("alpha");

        (await sim.PostAsync(path, body)).StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Health_is_ok()
    {
        await using var sim = new SimulatorHarness("gamma");

        (await sim.Http.GetAsync("/health")).StatusCode.Should().Be(HttpStatusCode.OK);
    }
}
