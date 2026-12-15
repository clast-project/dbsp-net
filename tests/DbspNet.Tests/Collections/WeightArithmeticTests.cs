// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Aggregators;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Collections;

/// <summary>
/// #49: weight and count sums are exact and narrowed once, so a total that fits doesn't depend on
/// the order its parts arrive in, and one that doesn't is one clean <see cref="OverflowException"/>
/// (docs/design-data-errors.md, "Built", #49). The SQL-level cases are in DataErrorTests and the
/// random-program gate (RandomProgramTests.WeightArithmetic_DoesNotDependOnRowOrder); these pin
/// the accumulators those don't reach directly.
/// </summary>
public class WeightArithmeticTests
{
    private const long Max = long.MaxValue;

    // Every order of three adds to one key: MAX, +1, −1. The partial sum crosses 2^63 in two orders.
    private static IEnumerable<long[]> Orders() =>
        [[Max, 1, -1], [Max, -1, 1], [1, Max, -1], [1, -1, Max], [-1, Max, 1], [-1, 1, Max]];

    public static TheoryData<int> OrderIndexes() => [0, 1, 2, 3, 4, 5];

    [Theory]
    [MemberData(nameof(OrderIndexes))]
    public void A_delta_builder_sums_a_key_exactly_in_any_order(int order)
    {
        var builder = new ZSetBuilder<string, Z64>();
        foreach (var w in Orders().ElementAt(order))
        {
            builder.Add("k", new Z64(w));
        }

        var built = builder.Build();
        Assert.Equal(Max, built.WeightOf("k").Value);
    }

    [Fact]
    public void A_delta_builder_raises_one_overflow_for_a_key_that_does_not_fit()
    {
        var builder = new ZSetBuilder<string, Z64>();
        builder.Add("k", new Z64(Max));
        builder.Add("j", new Z64(3));
        builder.Add("k", new Z64(1));
        Assert.Throws<OverflowException>(() => builder.Build());
    }

    [Fact]
    public void A_join_weight_product_past_the_range_is_held_exactly_until_the_key_is_built()
    {
        // 2^62·2 = 2^63 doesn't fit a long; less 1 it is long.MaxValue.
        var builder = new ZSetBuilder<string, Z64>();
        builder.AddProduct("k", new Z64(1L << 62), new Z64(2));
        builder.Add("k", new Z64(-1));
        Assert.Equal(Max, builder.Build().WeightOf("k").Value);

        var past = new ZSetBuilder<string, Z64>();
        past.AddProduct("k", new Z64(1L << 62), new Z64(2));
        Assert.Throws<OverflowException>(() => past.Build());
    }

    [Theory]
    [MemberData(nameof(OrderIndexes))]
    public void Core_count_star_sums_a_group_exactly_in_any_order(int order)
    {
        // Three rows, one weight each, enumerated in the order they were added.
        var weights = Orders().ElementAt(order);
        var group = ZSet.FromEntries(weights.Select((w, i) => ($"r{i}", new Z64(w))));
        Assert.Equal(Max, new CountStarAggregator<string>().Compute(group).Value);
        Assert.Equal(Max, group.SumWeights().Value);
    }

    [Fact]
    public void A_lazy_merged_group_is_not_empty_when_a_value_weight_does_not_fit()
    {
        // The delta's first value takes its weight past the range: emptiness doesn't need the
        // weight to fit, and a check that raised would raise or not by the order it visits values in.
        var before = ZSet.FromEntries<string, Z64>([("a", new Z64(Max))]);
        var delta = ZSet.FromEntries<string, Z64>([("a", new Z64(1)), ("b", new Z64(5))]);
        Assert.False(new LazyViewMergeMultiset<string>(before, delta).IsEmpty);
        Assert.False(new LazyMergeMultiset<string>(before, delta).IsEmpty);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_program_row_count_sums_exactly_and_raises_past_the_range(bool minusFirst)
    {
        SignedInputsMode.Enabled = true;
        try
        {
            var program = SqlProgram.Compile(
                ["CREATE TABLE t (k INT)", "CREATE VIEW v AS SELECT k FROM t"],
                new HashSet<string>(["v"], StringComparer.Ordinal));
            var t = program.Table("t");
            var output = program.Outputs["v"];
            t.Push([(new object?[] { 1 }, Max)]);
            program.Step();
            Assert.Equal(Max, output.RowCount); // the first read sums; later steps keep it current

            (object?[] Row, long Weight)[] tick = minusFirst ? [(new object?[] { 3 }, -1), (new object?[] { 2 }, 1)] : [(new object?[] { 2 }, 1), (new object?[] { 3 }, -1)];
            t.Push(tick);
            program.Step();
            Assert.Equal(Max, output.RowCount);

            t.Push([(new object?[] { 2 }, 1L)]);
            program.Step();
            Assert.Throws<OverflowException>(() => output.RowCount);
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    // A fold's visiting order isn't the test's to choose, so each fold below runs a +1/−1 delta
    // from MAX and again from MIN: whichever add it visits first, one of the two crosses ±2^63 if the
    // fold adds row by row, and neither does if it sums the delta exactly.
    private static readonly long[] Extremes = [Max, long.MinValue];

    [Fact]
    public void A_linear_count_folds_a_delta_exactly_in_any_order()
    {
        var aggregator = new LinearCountAggregator<long>(null);
        foreach (var start in Extremes)
        {
            var cell = new LinearLongCell { N = start };
            aggregator.Fold(cell, ZSet.FromEntries<long, Z64>([(1L, new Z64(1)), (2L, new Z64(-1))]));
            Assert.Equal(start, cell.N);
        }
    }

    [Fact]
    public void A_sums_row_presence_settles_a_delta_exactly_in_any_order()
    {
        foreach (var start in Extremes)
        {
            foreach (var order in new[] { new[] { 1L, -1L }, [-1L, 1L] })
            {
                var presence = start;
                Int128 summed = 0;
                foreach (var w in order)
                {
                    SumPresence.Track(summedWeight: true, ref presence, ref summed, 0L, w, ZSet<long, Z64>.Empty);
                }

                SumPresence.Settle(ref presence, summed);
                Assert.Equal(start, presence);
            }
        }
    }

    [Fact]
    public void A_window_count_partial_sums_exactly_in_any_order()
    {
        var count = new SqlCountStarAggregator();
        foreach (var order in Orders())
        {
            var acc = count.PartialNew();
            foreach (var w in order)
            {
                count.PartialAdd(acc, new StructuralRow(1), w);
            }

            Assert.Equal(Max, count.PartialResult(acc));
        }
    }

    private sealed class NoValue : ILinearAggregator<long, long>
    {
        public void Fold(ref object? state, ZSet<long, Z64> delta) => state ??= new object();

        public long Result(object? state) => 0;

        public bool IsZero(object? state) => true;

        public void WriteState(System.Buffers.IBufferWriter<byte> writer, object? state)
        {
        }

        public object? ReadState(ReadOnlySpan<byte> blob) => null;
    }

    [Fact]
    public void A_linear_aggregate_sums_a_groups_delta_weight_exactly_in_any_order()
    {
        // The group's weight is its COUNT(*): MAX (or MIN), then +1 on one value and −1 on another.
        foreach (var start in Extremes)
        {
            InputHandle<ZSet<(string, long), Z64>>? input = null;
            OutputHandle<ZSet<(string Key, long Value), Z64>>? output = null;
            var circuit = RootCircuit.Build(b =>
            {
                var (h, s) = b.ZSetInput<(string, long), Z64>();
                input = h;
                output = b.Output(b.LinearAggregate(b.GroupProject(s, r => r.Item1, r => r.Item2), new NoValue()));
            });
            input!.Push(ZSet.FromEntries<(string, long), Z64>([(("g", 1L), new Z64(start))]));
            circuit.Step();
            input.Push(ZSet.FromEntries<(string, long), Z64>([(("g", 2L), new Z64(1)), (("g", 3L), new Z64(-1))]));
            circuit.Step(); // per-row, one of the two starts raises here
            Assert.True(output!.Current.IsEmpty); // the group was present and still is: no change
        }
    }

    private static ITraceBlockFormat OneIntColumn() =>
        TraceBlockFormats.Create(new Schema([new SchemaColumn("k", new SqlIntegerType(false))]), Schema.Empty)!;

    [Fact]
    public void A_spilling_delta_raises_a_carried_rest_its_runs_cannot_bring_back_in_range()
    {
        // A join product past 2^64 (no two long halves hold it) with nothing to cancel it. Every chunk
        // carried it to the next, forever (found by the forced-spill suite); now it is a clean
        // overflow at Build.
        var store = new SpillingRows(OneIntColumn(), chunkRows: 2, alwaysBlocked: true, capacity: 2);
        store.AddExact(new StructuralRow(7), (Int128)Max * 3);
        Assert.Throws<OverflowException>(() => store.Build());

        // Under 2^64 the rest settles as two halves, two runs, and the row's overflow is raised when
        // it is read: runs are summed exactly on read and narrowed there.
        var halves = new SpillingRows(OneIntColumn(), chunkRows: 2, alwaysBlocked: true, capacity: 2);
        halves.AddExact(new StructuralRow(7), (Int128)Max * 2 - 5);
        var built = halves.Build();
        Assert.Throws<OverflowException>(() => built.WeightOf(new StructuralRow(7)));
    }

    [Fact]
    public void A_spilling_delta_holds_a_carried_rest_in_pieces_when_its_runs_bring_it_back()
    {
        // −MAX freezes into a run first (two rows fill a chunk); then a rest of 2·MAX − 1 that no
        // chunk holds goes in as pieces, and the row's runs sum to MAX − 1.
        var row = new StructuralRow(7);
        var store = new SpillingRows(OneIntColumn(), chunkRows: 2, alwaysBlocked: true, capacity: 2);
        store.Add(row, new Z64(-Max));
        store.Add(new StructuralRow(8), new Z64(1));
        store.AddExact(row, (Int128)Max * 2 - 1);
        var built = store.Build();
        Assert.Equal(Max - 1, built.WeightOf(row).Value);
        Assert.Equal(1, built.WeightOf(new StructuralRow(8)).Value);
    }

    [Fact]
    public void Runs_of_one_row_across_traces_consolidate_exactly()
    {
        // A parallel view's shards counted together (CountRowsAcross): the row's runs are MAX, +1
        // and −1 in three traces, a partial sum past the range in the order they are read.
        var format = OneIntColumn();
        var row = new StructuralRow(7);
        var traces = new[] { Max, 1, -1 }.Select(w =>
        {
            var trace = new BlockedZSetTrace(format);
            trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, new Z64(w))]));
            trace.Idle(); // freeze into a run
            return trace.Trace;
        }).ToList();
        Assert.Equal(1, BlockedIndexedTrace.CountRowsAcross(traces));
    }
}
