using Aggregator.Ingestion.Core;
using Aggregator.Ingestion.Writing.Batching;
using Aggregator.Modules.Ticks.Contracts;
using AwesomeAssertions;

namespace Aggregator.UnitTests.Ingestion.Writing;

public sealed class BatchAssemblerTests
{
    [Fact]
    public void Deribit_preserves_out_of_order_receipts_and_the_sequence_of_a_conflicting_record()
    {
        var first = Kit.Record("trade") with { TradeSequence = 103 };
        var conflicting = first with { TradeSequence = 101 };
        var batch = BatchAssembler.Assemble([
            new IngestItem(first.ProviderId, first, null, 0, 103),
            new IngestItem(first.ProviderId, conflicting, null, 0, 101)]);

        Assert.Equal(first, Assert.Single(batch.Records));
        var rejection = Assert.Single(batch.Rejected);
        Assert.Equal(101, rejection.TradeSequence);
        Assert.Equal(RejectReasonCodes.Conflict, rejection.ReasonCode);
        Assert.Empty(batch.Checkpoints);
    }

    [Fact]
    public void Identical_market_fields_with_distinct_observation_ids_survive_assembly()
    {
        var first = Kit.Record("observation-1") with { Observation = new TradeFields("BTCUSD", 1.5m, 10m, 100m, "b", "l", "") };
        var second = first with { TradeId = "observation-2" };
        var batch = BatchAssembler.Assemble(new[] { first, second, first }
            .Select(r => new IngestItem(r.ProviderId, r, null, null, null)).ToList());

        Assert.Equal(new[] { first, second }, batch.Records);
        Assert.Empty(batch.Rejected);
    }

    [Fact]
    public void Same_key_and_content_inside_the_batch_keeps_the_first_only()
    {
        var command = BatchAssembler.Assemble([Kit.Item("a"), Kit.Item("b"), Kit.Item("a")]);

        command!.Records.Select(r => r.TradeId).Should().Equal("a", "b");
        command.Rejected.Should().BeEmpty();
    }

    [Fact]
    public void Same_key_with_different_content_keeps_the_first_and_quarantines_the_second_as_conflict()
    {
        var first = new IngestItem("p1", Kit.Record("a", volume: 10), null, null, null);
        var second = new IngestItem("p1", Kit.Record("a", volume: 99), null, null, null);

        var command = BatchAssembler.Assemble([first, second]);

        command!.Records.Should().ContainSingle().Which.Volume.Should().Be(10);
        command.Rejected.Should().ContainSingle().Which.ReasonCode.Should().Be(RejectReasonCodes.Conflict);
    }

    [Fact]
    public void Checkpoint_is_the_maximum_epoch_seq_per_provider()
    {
        var command = BatchAssembler.Assemble([
            Kit.Item("a", "p1", epoch: 1, seq: 5),
            Kit.Item("b", "p1", epoch: 1, seq: 9),
            Kit.Item("c", "p1", epoch: 1, seq: 7),
            Kit.Item("d", "p2", epoch: 3, seq: 1),
            Kit.Item("e", "p2", epoch: 2, seq: 100),
            Kit.Item("f", "p3")]);

        command!.Checkpoints.Should().BeEquivalentTo(new Dictionary<string, SequenceCheckpoint>
        {
            ["p1"] = new(1, 9),
            ["p2"] = new(3, 1),
        });
    }

    [Fact]
    public void Rejections_travel_with_the_batch_and_empty_input_gives_nothing()
    {
        var rejection = new RejectedRecord("p1", "{bad", RejectReasonCodes.Malformed, "bad json", Kit.T0);

        var command = BatchAssembler.Assemble([new IngestItem("p1", null, rejection, null, null)]);

        command!.Rejected.Should().ContainSingle();
        BatchAssembler.Assemble([]).Records.Should().BeEmpty();
    }
}
