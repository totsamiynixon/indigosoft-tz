using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Simulator.Faults;
using Simulator.Storage;

namespace Simulator.Tests;

public class StorageAndFaultStateTests
{
    [Fact]
    public void Ring_buffer_overwrites_the_oldest_item_when_full()
    {
        var buffer = new RingBuffer<int>(3);

        for (var i = 1; i <= 5; i++)
        {
            buffer.Add(i);
        }

        buffer.Count.Should().Be(3);
        Enumerable.Range(0, 3).Select(i => buffer[i]).Should().Equal(3, 4, 5);
    }

    [Fact]
    public void Ring_buffer_rejects_out_of_range_access_and_can_be_cleared()
    {
        var buffer = new RingBuffer<int>(2);
        buffer.Add(1);

        var read = () => buffer[1];
        read.Should().Throw<ArgumentOutOfRangeException>();
        buffer.Clear();
        buffer.Count.Should().Be(0);
    }

    [Fact]
    public void Fault_windows_open_expire_and_reset()
    {
        var time = new FakeTimeProvider();
        var faults = new FaultState(time);
        faults.Stall(TimeSpan.FromSeconds(10));
        faults.Duplicates(0.2, TimeSpan.FromSeconds(5));
        faults.Unavailable(503, TimeSpan.FromSeconds(5));

        faults.IsStalled.Should().BeTrue();
        faults.DuplicateRate.Should().Be(0.2);
        faults.UnavailableStatus.Should().Be(503);

        time.Advance(TimeSpan.FromSeconds(6));
        faults.DuplicateRate.Should().Be(0);
        faults.UnavailableStatus.Should().BeNull();
        faults.IsStalled.Should().BeTrue();

        faults.Reset();
        faults.IsStalled.Should().BeFalse();
        faults.RateMultiplier.Should().Be(1);
    }

    [Fact]
    public async Task Fault_state_is_safe_under_concurrent_writers_and_readers()
    {
        var faults = new FaultState(new FakeTimeProvider());
        var writers = Enumerable.Range(0, 4).Select(i => Task.Run(() =>
        {
            for (var n = 0; n < 5_000; n++)
            {
                faults.Duplicates(i / 10.0, TimeSpan.FromSeconds(1));
                faults.Reset();
            }
        }));
        var reader = Task.Run(() =>
        {
            for (var n = 0; n < 20_000; n++)
            {
                faults.DuplicateRate.Should().BeInRange(0, 0.3);
            }
        });

        await Task.WhenAll(writers.Append(reader));
    }
}
