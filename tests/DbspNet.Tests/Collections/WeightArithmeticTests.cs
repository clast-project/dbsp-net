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

    [Fact]
    public void Deferred_join_products_past_int128_are_an_overflow_not_a_wrapped_zero()
    {
        // MIN·MIN = 2^126; four of them are 2^128, which an Int128 sum wraps to 0 (an empty set).
        var builder = new ZSetBuilder<string, Z64>();
        for (var i = 0; i < 4; i++)
        {
            builder.AddProduct("k", new Z64(long.MinValue), new Z64(long.MinValue));
        }

        Assert.Throws<OverflowException>(() => builder.Build());
    }

    [Fact]
    public void Deferred_join_products_whose_sum_passes_int128_still_cancel_exactly()
    {
        // 2·MIN·MIN (2^127, past Int128) + 2·MIN·MAX = 2^64; with MIN, then −1, the total is MAX. The
        // deferred net is 2^64 − 1 against a stored MIN: more than two long halves can carry.
        var builder = new ZSetBuilder<string, Z64>();
        builder.AddProduct("k", new Z64(long.MinValue), new Z64(long.MinValue));
        builder.AddProduct("k", new Z64(long.MinValue), new Z64(long.MinValue));
        builder.AddProduct("k", new Z64(long.MinValue), new Z64(Max));
        builder.AddProduct("k", new Z64(long.MinValue), new Z64(Max));
        builder.Add("k", new Z64(long.MinValue));
        builder.Add("k", new Z64(-1));
        Assert.Equal(Max, builder.Build().WeightOf("k").Value);
    }

    [Fact]
    public void A_deferred_net_of_almost_2_pow_64_moves_a_key_from_min_to_max()
    {
        // (2^32 − 1)(2^32 + 1) = 2^64 − 1: from MIN that is MAX.
        var builder = new ZSetBuilder<string, Z64>();
        builder.Add("k", new Z64(long.MinValue));
        builder.AddProduct("k", new Z64(uint.MaxValue), new Z64((long)uint.MaxValue + 2));
        Assert.Equal(Max, builder.Build().WeightOf("k").Value);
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

    [Fact]
    public void A_parallel_row_count_sums_shard_totals_before_narrowing()
    {
        // Row 1 at MAX, then +1 on one row and −1 on another, over many pairs: whenever the +1 lands
        // on row 1's shard and the −1 on the other, that shard's total alone is past the range,
        // though the view's isn't. The pair is taken back each time.
        SignedInputsMode.Enabled = true;
        try
        {
            Assert.True(SqlProgram.TryCompileParallel(
                ["CREATE TABLE t (k INT)", "CREATE VIEW v AS SELECT k FROM t"],
                new HashSet<string>(["v"], StringComparer.Ordinal),
                2,
                out var program));
            using var running = program!; // its two worker threads stop only on Dispose
            var t = running.Table("t");
            var output = running.Outputs["v"];
            t.Push([(new object?[] { 1 }, Max)]);
            running.Step();
            Assert.Equal(Max, output.RowCount);
            for (var plus = 2; plus < 8; plus++)
            {
                for (var minus = 8; minus < 14; minus++)
                {
                    t.Push([(new object?[] { plus }, 1L), (new object?[] { minus }, -1L)]);
                    running.Step();
                    Assert.Equal(Max, output.RowCount);
                    t.Push([(new object?[] { plus }, -1L), (new object?[] { minus }, 1L)]);
                    running.Step();
                    Assert.Equal(Max, output.RowCount);
                }
            }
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
        // A join product past 2^64 with nothing to cancel it. Every chunk carried it to the next,
        // forever (found by the forced-spill suite); now it is a clean overflow at Build: no run can
        // bring it back (ExactWeights.Piece).
        var store = new SpillingRows(OneIntColumn(), chunkRows: 2, alwaysBlocked: true, capacity: 2);
        store.AddExact(new StructuralRow(7), (Int128)Max * 4);
        Assert.Throws<OverflowException>(() => store.Build());

        // A rest the runs could bring back goes in as long-sized pieces, a run each, and the row's
        // overflow is raised when it is read: runs are summed exactly on read and narrowed there.
        var row = new StructuralRow(7);
        var some = new SpillingRows(OneIntColumn(), chunkRows: 2, alwaysBlocked: true, capacity: 2);
        some.Add(row, new Z64(5));
        some.Add(new StructuralRow(8), new Z64(1)); // two rows fill a chunk: a run
        some.AddExact(row, (Int128)Max * 2);
        var pieces = some.Build();
        Assert.Throws<OverflowException>(() => pieces.WeightOf(row));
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
    public void A_spilling_delta_lets_min_runs_bring_back_a_rest_past_runs_times_max()
    {
        // Three runs hold the row at MIN; a rest of 4·MAX + 3 (= MAX − 3·MIN) brings it to MAX. A
        // bound of (runs + 1)·MAX, as if a run held at most −MAX, refused it.
        var row = new StructuralRow(7);
        var store = new SpillingRows(OneIntColumn(), chunkRows: 2, alwaysBlocked: true, capacity: 2);
        for (var i = 0; i < 3; i++)
        {
            store.Add(row, new Z64(long.MinValue));
            store.Add(new StructuralRow(8), new Z64(1)); // two rows fill a chunk: a run
        }

        store.AddExact(row, (Int128)Max * 4 + 3);
        var built = store.Build();
        Assert.Equal(Max, built.WeightOf(row).Value);
        Assert.Equal(3, built.WeightOf(new StructuralRow(8)).Value);
    }

    [Theory]
    [InlineData(3, true)] // MAX − 3·MIN = 4·MAX + 3: three runs at MIN bring it to MAX
    [InlineData(3, false)]
    public void A_spill_piece_bound_is_as_asymmetric_as_a_long(int runs, bool positive)
    {
        // The bound a carried rest must meet: MAX + runs·2^63 above, MIN − runs·MAX below. A store's
        // build reaches it with slack (its last chunk takes a piece first); this pins the bound.
        var most = (Int128)Max + (Int128)runs * -(Int128)long.MinValue;
        var least = (Int128)long.MinValue - (Int128)runs * Max;
        var edge = positive ? most : least;
        var past = positive ? most + 1 : least - 1;
        Assert.Equal(positive ? Max : long.MinValue, ExactWeights.Piece(edge, runs));
        Assert.Throws<OverflowException>(() => ExactWeights.Piece(past, runs));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_spilling_delta_cancels_a_carried_rest_against_a_wide_weight_in_either_order(bool exactFirst)
    {
        // Four MAX adds to a row (three set aside past the first) and the inverse product −3·MAX: the
        // row ends at MAX. Adds first, the 3·MAX rest is carried to the build and was bounded apart
        // from the −3·MAX held wide, so the build raised; exact add first, they always met.
        var row = new StructuralRow(7);
        var store = new SpillingRows(OneIntColumn(), chunkRows: 8, alwaysBlocked: true, capacity: 8);
        if (exactFirst)
        {
            store.AddExact(row, -3 * (Int128)Max);
        }

        for (var i = 0; i < 4; i++)
        {
            store.Add(row, new Z64(Max));
        }

        if (!exactFirst)
        {
            store.AddExact(row, -3 * (Int128)Max);
        }

        Assert.Equal(Max, store.Build().WeightOf(row).Value);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_spilling_grouped_delta_cancels_a_carried_rest_against_a_wide_weight_in_either_order(bool exactFirst)
    {
        var key = new StructuralRow(7);
        var noValue = new StructuralRow(Array.Empty<object?>());
        var store = new SpillingGroups(OneIntColumn(), chunkEntries: 8, alwaysBlocked: true);
        if (exactFirst)
        {
            store.AddExact(key, noValue, -3 * (Int128)Max);
        }

        for (var i = 0; i < 4; i++)
        {
            store.Add(key, noValue, new Z64(Max));
        }

        if (!exactFirst)
        {
            store.AddExact(key, noValue, -3 * (Int128)Max);
        }

        var built = store.Build();
        Assert.Equal(1, built.GroupCount);
        foreach (var (_, group) in built)
        {
            Assert.Equal(Max, group.WeightOf(noValue).Value);
        }
    }

    [Fact]
    public void A_spilling_delta_holds_wide_weights_once_rather_than_in_every_run()
    {
        // 200 rows at 2^100 (a join product), then 400 other rows freezing 200 chunks, then the
        // inverse products: each wide row ends at 5. Carried through the chunks, every freeze wrote a
        // long's worth of each wide row (200 × 200 entries) and carried the rest on.
        var store = new SpillingRows(OneIntColumn(), chunkRows: 2, alwaysBlocked: true, capacity: 2);
        var wide = (Int128)1 << 100;
        for (var i = 0; i < 200; i++)
        {
            store.AddExact(new StructuralRow(i), wide);
        }

        for (var i = 1000; i < 1400; i++)
        {
            store.Add(new StructuralRow(i), new Z64(1));
        }

        Assert.True(store.Count <= 600, $"{store.Count} entries held for 600 rows");
        for (var i = 0; i < 200; i++)
        {
            store.AddExact(new StructuralRow(i), 5 - wide);
        }

        var built = store.Build();
        Assert.Equal(5, built.WeightOf(new StructuralRow(0)).Value);
        Assert.Equal(5, built.WeightOf(new StructuralRow(199)).Value);
        Assert.Equal(1, built.WeightOf(new StructuralRow(1000)).Value);
        Assert.Equal(600, built.Count);
    }

    [Fact]
    public void A_spilling_grouped_delta_holds_wide_weights_once_rather_than_in_every_run()
    {
        var store = new SpillingGroups(OneIntColumn(), chunkEntries: 2, alwaysBlocked: true);
        var noValue = new StructuralRow(Array.Empty<object?>());
        var wide = (Int128)1 << 100;
        for (var i = 0; i < 200; i++)
        {
            store.AddExact(new StructuralRow(i), noValue, wide);
        }

        for (var i = 1000; i < 1400; i++)
        {
            store.Add(new StructuralRow(i), noValue, new Z64(1));
        }

        Assert.True(store.FrozenRuns <= 200, $"{store.FrozenRuns} runs for 400 rows in two-entry chunks");
        for (var i = 0; i < 200; i++)
        {
            store.AddExact(new StructuralRow(i), noValue, 5 - wide);
        }

        var built = store.Build();
        Assert.Equal(600, built.GroupCount);
        foreach (var (key, group) in built)
        {
            Assert.Equal((int)key[0]! < 1000 ? 5 : 1, group.WeightOf(noValue).Value);
        }
    }

    [Fact]
    public void A_row_count_across_traces_adds_runs_and_managed_levels_before_narrowing()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // the levels these assert stay unfrozen: at High or above every insert freezes (§5.28)
        // The row is MAX and +1 in two frozen runs and −1 in a level not yet frozen: the runs alone
        // are past the range, the row isn't.
        var format = OneIntColumn();
        var row = new StructuralRow(7);
        var traces = new[] { Max, 1, -1 }.Select((w, i) =>
        {
            BlockedZSetTrace trace;
            using (TraceBlocksMode.Use(join: true, freezeEntries: i < 2 ? 1 : 1_000_000))
            {
                trace = new BlockedZSetTrace(format);
            }

            trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, new Z64(w))]));
            if (i < 2)
            {
                trace.Idle(); // freeze into a run
            }

            return trace.Trace;
        }).ToList();
        Assert.Empty(traces[2].RunEntries); // the −1 is still a managed level
        Assert.Equal(1, BlockedIndexedTrace.CountRowsAcross(traces));
    }

    [Fact]
    public void A_blocked_semi_join_adds_a_frozen_entrys_product_before_narrowing()
    {
        // A frozen left entry of weight 2^62 against a right delta of +2 is 2^63; the left delta's
        // 1 − 2^62 against it is 2 − 2^63. The output delta is +2, though the first product alone
        // doesn't fit.
        var key = new Schema([new SchemaColumn("k", new SqlIntegerType(false))]);
        var value = new Schema([new SchemaColumn("a", new SqlIntegerType(false))]);
        var noValue = new StructuralRow(Array.Empty<object?>());
        InputHandle<ZSet<(StructuralRow, StructuralRow), Z64>>? left = null, right = null;
        OutputHandle<ZSet<StructuralRow, Z64>>? output = null;
        RootCircuit circuit;
        using (TraceBlocksMode.Use(join: true, freezeEntries: 1, blockEntries: 4))
        {
            circuit = RootCircuit.Build(b =>
            {
                var (lh, ls) = b.ZSetInput<(StructuralRow, StructuralRow), Z64>();
                var (rh, rs) = b.ZSetInput<(StructuralRow, StructuralRow), Z64>();
                (left, right) = (lh, rh);
                output = b.Output(b.BlockedInnerJoin(
                    b.GroupProject(ls, r => r.Item1, r => r.Item2),
                    b.GroupProject(rs, r => r.Item1, r => r.Item2),
                    TraceBlockFormats.Create(key, value)!,
                    TraceBlockFormats.Create(key, Schema.Empty)!,
                    cells => new StructuralRow(cells),
                    outputMode: BlockedJoinOutput.Left));
            });
        }

        var k = new StructuralRow(1);
        var a = new StructuralRow(5);
        left!.Push(ZSet.FromEntries<(StructuralRow, StructuralRow), Z64>([((k, a), new Z64(1L << 62))]));
        circuit.Step();
        Assert.True(output!.Current.IsEmpty);

        left.Push(ZSet.FromEntries<(StructuralRow, StructuralRow), Z64>([((k, a), new Z64(1 - (1L << 62)))]));
        right!.Push(ZSet.FromEntries<(StructuralRow, StructuralRow), Z64>([((k, noValue), new Z64(2))]));
        circuit.Step();
        var only = Assert.Single(output.Current);
        Assert.Equal(2, only.Value.Value);
    }

    [Theory]
    [InlineData("inner")]
    [InlineData("left")]
    [InlineData("blocked")]
    public void A_residual_error_on_a_pair_at_max_in_both_terms_cancels_rather_than_overflowing(string join)
    {
        // The tick deletes a left row of weight MAX and inserts a matching right row of weight MAX:
        // the pair forms at −MAX·MAX and +MAX·MAX and exists in neither state, so its residual error
        // must not fail the step. A checked product overflowed while holding the error.
        static bool Residual(IEnumerable<object?> cells) =>
            cells.Contains(9) ? throw new OverflowException("residual") : true;
        var key = new Schema([new SchemaColumn("k", new SqlIntegerType(false))]);
        var value = new Schema([new SchemaColumn("a", new SqlIntegerType(false))]);
        InputHandle<ZSet<(StructuralRow, StructuralRow), Z64>>? left = null, right = null;
        OutputHandle<ZSet<StructuralRow, Z64>>? output = null;
        RootCircuit circuit;
        using (TraceBlocksMode.Use(join: join == "blocked", freezeEntries: 1, blockEntries: 4))
        {
            circuit = RootCircuit.Build(b =>
            {
                var (lh, ls) = b.ZSetInput<(StructuralRow, StructuralRow), Z64>();
                var (rh, rs) = b.ZSetInput<(StructuralRow, StructuralRow), Z64>();
                (left, right) = (lh, rh);
                var l = b.GroupProject(ls, r => r.Item1, r => r.Item2);
                var r = b.GroupProject(rs, r => r.Item1, r => r.Item2);
                output = b.Output(join switch
                {
                    "inner" => b.IncrementalInnerJoin(
                        l, r, (_, lv, rv) => new StructuralRow(lv[0], rv[0]), residual: row => Residual([row[0], row[1]])),
                    "left" => b.ResidualLeftJoin(
                        l, r, (_, lv, rv) => new StructuralRow(lv[0], rv[0]), (_, lv) => new StructuralRow(lv[0], null),
                        null, null, null, null, (_, lv, rv) => Residual([lv[0], rv[0]])),
                    _ => b.BlockedInnerJoin(
                        l, r, TraceBlockFormats.Create(key, value)!, TraceBlockFormats.Create(key, value)!,
                        cells => new StructuralRow(cells), residual: cells => Residual(cells)),
                });
            });
        }

        var k = new StructuralRow(1);
        left!.Push(ZSet.FromEntries<(StructuralRow, StructuralRow), Z64>([((k, new StructuralRow(5)), new Z64(Max))]));
        circuit.Step();

        left.Push(ZSet.FromEntries<(StructuralRow, StructuralRow), Z64>([((k, new StructuralRow(5)), new Z64(-Max))]));
        right!.Push(ZSet.FromEntries<(StructuralRow, StructuralRow), Z64>([((k, new StructuralRow(9)), new Z64(Max))]));
        circuit.Step();
        Assert.DoesNotContain(output!.Current, e => e.Key.Count > 1 && Equals(e.Key[1], 9));

        // The same pair in the new state is a real error.
        left.Push(ZSet.FromEntries<(StructuralRow, StructuralRow), Z64>([((k, new StructuralRow(5)), Z64.One)]));
        Assert.Throws<OverflowException>(() => circuit.Step());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_spilling_delta_spills_a_stream_of_exact_adds(bool pastLong)
    {
        // Exact adds alone (wide join products) must freeze chunks as plain adds do: one that
        // doesn't fit a long is set aside rather than counted in the chunk, and counts too.
        var store = new SpillingRows(OneIntColumn(), chunkRows: 2, alwaysBlocked: true, capacity: 2);
        Int128 weight = pastLong ? (Int128)Max * 2 : 1L << 40;
        for (var i = 0; i < 6; i++)
        {
            store.AddExact(new StructuralRow(i), weight);
        }

        // A weight past a long is held beside the chunk, not in it (its row has no run to spill to).
        Assert.Equal(pastLong ? 0 : 3, store.FrozenRuns);
        for (var i = 0; i < 6; i++)
        {
            store.AddExact(new StructuralRow(i), 5 - weight);
        }

        var built = store.Build();
        for (var i = 0; i < 6; i++)
        {
            Assert.Equal(5, built.WeightOf(new StructuralRow(i)).Value);
        }
    }

    [Fact]
    public void A_spilling_delta_spills_plain_adds_its_chunk_sets_aside()
    {
        // MAX added to one row over and over: every add after the first overflows the row's sum and
        // is set aside, so the chunk's count stays at one. The set-aside adds count toward the
        // budget, or the list grows until Build.
        var row = new StructuralRow(7);
        var store = new SpillingRows(OneIntColumn(), chunkRows: 2, alwaysBlocked: true, capacity: 2);
        for (var i = 0; i < 6; i++)
        {
            store.Add(row, new Z64(Max));
        }

        Assert.True(store.FrozenRuns > 0, "six adds set aside never froze a two-row chunk");
        for (var i = 0; i < 5; i++)
        {
            store.Add(row, new Z64(-Max));
        }

        Assert.Equal(Max, store.Build().WeightOf(row).Value);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_spilling_grouped_delta_spills_a_stream_of_exact_adds(bool pastLong)
    {
        var store = new SpillingGroups(OneIntColumn(), chunkEntries: 2, alwaysBlocked: true);
        var noValue = new StructuralRow(Array.Empty<object?>());
        Int128 weight = pastLong ? (Int128)Max * 2 : 1L << 40;
        for (var i = 0; i < 6; i++)
        {
            store.AddExact(new StructuralRow(i), noValue, weight);
        }

        Assert.Equal(pastLong ? 0 : 3, store.FrozenRuns);
        for (var i = 0; i < 6; i++)
        {
            store.AddExact(new StructuralRow(i), noValue, 5 - weight);
        }

        var built = store.Build();
        Assert.Equal(6, built.GroupCount);
        foreach (var (_, group) in built)
        {
            Assert.Equal(5, group.WeightOf(noValue).Value);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_blocked_view_count_raises_for_a_row_past_the_range_once_its_parts_are_combined(bool frozen)
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // the levels these assert stay unfrozen: at High or above every insert freezes (§5.28)
        // The row is MAX (a run, or a managed level) and +1 in a managed level: its weight is past
        // the range, so counting the rows reads it as an overflow. Counted as present, it was a
        // silently wrong count. Statistics still count it; −1 brings it back.
        var format = OneIntColumn();
        var row = new StructuralRow(7);
        BlockedZSetTrace trace;
        using (TraceBlocksMode.Use(join: true, freezeEntries: 1_000_000))
        {
            trace = new BlockedZSetTrace(format);
        }

        trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, new Z64(Max))]));
        if (frozen)
        {
            trace.Idle(); // freeze into a run
        }

        trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, Z64.One)]));
        Assert.Throws<OverflowException>(() => trace.Trace.CountRows());
        Assert.Throws<OverflowException>(() => trace.Count);
        Assert.Equal(1, trace.RetainedRows);
        Assert.Throws<OverflowException>(() => BlockedIndexedTrace.CountRowsAcross([trace.Trace]));

        trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, new Z64(-1))]));
        Assert.Equal(1, trace.Count);
        Assert.Equal(1, trace.Trace.CountRows());
    }

    [Fact]
    public void A_blocked_view_counted_before_a_row_passes_the_range_still_steps_and_raises_on_read()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // the levels these assert stay unfrozen: at High or above every insert freezes (§5.28)
        // The count is kept at each step once read. A row past the range must not fail the step
        // that keeps it (the next delta may bring it back), and must raise when the count is read,
        // as it does when the count is first read then. Levels not yet merged: a merged run's row
        // must fit (the next test).
        var row = new StructuralRow(7);
        BlockedZSetTrace trace;
        using (TraceBlocksMode.Use(join: true, freezeEntries: 1_000_000))
        {
            trace = new BlockedZSetTrace(OneIntColumn());
        }

        trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, new Z64(Max))]));
        Assert.Equal(1, trace.Count);

        trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, Z64.One)]));
        trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, Z64.One)]));
        Assert.Throws<OverflowException>(() => trace.Count);
        Assert.Equal(1, trace.RetainedRows);

        trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, new Z64(-2))]));
        Assert.Equal(1, trace.Count);
        Assert.Equal(Max, trace.WeightOf(row).Value);
    }

    [Fact]
    public void A_blocked_trace_merge_raises_for_a_row_past_the_range_rather_than_wrapping()
    {
        // Each tick freezes into a run that merges with the last: MAX and +1 merged wrapped to MIN, a
        // silently wrong row. A row a merged run holds must fit, so it is the overflow.
        var row = new StructuralRow(7);
        BlockedZSetTrace trace;
        using (TraceBlocksMode.Use(join: true, freezeEntries: 1))
        {
            trace = new BlockedZSetTrace(OneIntColumn());
        }

        trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, new Z64(Max))]));
        trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, new Z64(-1))]));
        Assert.Equal(Max - 1, trace.WeightOf(row).Value);
        Assert.Throws<OverflowException>(() =>
        {
            trace.Integrate(ZSet.FromEntries<StructuralRow, Z64>([(row, new Z64(2))]));
            trace.Idle();
            return trace.WeightOf(row);
        });
    }

    [Fact]
    public void A_blocked_trace_merging_several_runs_sums_a_row_exactly_before_narrowing()
    {
        // A spilled delta's three runs hold the row at MAX, +1 and −1; the trace adopts and merges
        // them at once. The partial sum crosses the range, the row (MAX) doesn't.
        var row = new StructuralRow(7);
        var store = new SpillingRows(OneIntColumn(), chunkRows: 2, alwaysBlocked: true, capacity: 2);
        var filler = 100;
        foreach (var w in new[] { Max, 1, -1 })
        {
            store.Add(row, new Z64(w));
            store.Add(new StructuralRow(filler++), Z64.One); // two rows fill a chunk: a run
        }

        var trace = new BlockedZSetTrace(OneIntColumn());
        trace.Integrate(store.Build());
        trace.Idle();
        Assert.Equal(Max, trace.WeightOf(row).Value);
        Assert.Equal(4, trace.Count);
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
