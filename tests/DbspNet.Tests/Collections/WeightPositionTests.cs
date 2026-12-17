// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Aggregators;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Collections;

/// <summary>
/// #55, the follow-up to #49: a key's weight held across ticks, a row's position (the copies
/// before it) and the counts of AVG and the quantile sketches are never wrapped silently. A held
/// weight that doesn't fit is an <see cref="OverflowException"/>; a position is counted exactly,
/// so a cut (LIMIT, OFFSET, a rank filter) past 2^63 keeps the right rows, and a RANK or ROW_NUMBER
/// output past BIGINT is an overflow on every engine and in the batch oracle. The random-program
/// gate (RandomProgramTests.WeightArithmetic_DoesNotDependOnRowOrder) plants heavy rows in these
/// programs too; these pin each site family directly.
/// </summary>
public class WeightPositionTests
{
    private const long Max = long.MaxValue;

    private const string Table = "CREATE TABLE t (k INT, p INT, x INT)";

    private static (object?[] Row, long Weight) R(int k, int p, int x, long w) => ([k, p, x], w);

    // The view over t, compiled as a serial program, after each tick's push (signed inputs).
    private static ZSet<StructuralRow, Z64> Engine(string view, params (object?[] Row, long Weight)[][] ticks) =>
        Engine(view, blocks: true, ticks);

    // As above, with the operators' state as blocks (the default) or managed (blocks off).
    private static ZSet<StructuralRow, Z64> Engine(string view, bool blocks, params (object?[] Row, long Weight)[][] ticks)
    {
        using var mode = blocks ? null : TraceBlocksMode.Use(join: false);
        SignedInputsMode.Enabled = true;
        try
        {
            var program = SqlProgram.Compile([Table, "CREATE VIEW v AS " + view], new HashSet<string>(["v"], StringComparer.Ordinal));
            foreach (var tick in ticks)
            {
                program.Table("t").Push(tick);
                program.Step();
            }

            return program.Outputs["v"].CurrentView;
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    // The batch oracle over the ticks' net input.
    private static ZSet<StructuralRow, Z64> Oracle(string view, params (object?[] Row, long Weight)[][] ticks)
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(Table));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(view))).Query;
        var input = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (row, w) in ticks.SelectMany(t => t))
        {
            input.Add(new StructuralRow(row), new Z64(w));
        }

        var ctx = new BatchEvalContext(
            new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal) { ["t"] = input.Build() },
            new Dictionary<CteRef, ZSet<StructuralRow, Z64>>());
        return BatchPlanEvaluator.Evaluate(plan, ctx);
    }

    private static void AssertRows(ZSet<StructuralRow, Z64> actual, params (object?[] Row, long Weight)[] expected)
    {
        Assert.Equal(expected.Length, actual.Count);
        foreach (var (row, w) in expected)
        {
            Assert.Equal(w, actual.WeightOf(new StructuralRow(row)).Value);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Positions: LIMIT / OFFSET (TopKOp, BatchTopK)

    [Fact]
    public void A_limit_window_whose_end_passes_the_range_holds_limit_rows()
    {
        // OFFSET 1 + LIMIT MAX is past 2^63: positions [1, MAX + 1), MAX − 1 copies of the first row
        // and one of the second.
        const string view = "SELECT k FROM t ORDER BY x LIMIT 9223372036854775807 OFFSET 1";
        (object?[], long)[] tick = [R(1, 0, 1, Max), R(2, 0, 2, 5)];
        (object?[], long)[] expected = [([1], Max - 1), ([2], 1)];
        AssertRows(Engine(view, tick), expected);
        AssertRows(Oracle(view, tick), expected);
    }

    [Fact]
    public void An_offset_without_a_limit_keeps_rows_whose_positions_pass_the_range()
    {
        // No LIMIT is no end: the second row's positions [MAX, MAX + 5) are all kept.
        const string view = "SELECT k FROM t ORDER BY x OFFSET 1";
        (object?[], long)[] tick = [R(1, 0, 1, Max), R(2, 0, 2, 5)];
        (object?[], long)[] expected = [([1], Max - 1), ([2], 5)];
        AssertRows(Engine(view, tick), expected);
        AssertRows(Oracle(view, tick), expected);
    }

    // ---------------------------------------------------------------------------------------------
    // Positions: a rank cut (the partitioned TOP-K operators, BatchPartitionedTopK)

    // Each rank function, on the compact operator with blocks and managed, and on the legacy operator.
    public static TheoryData<string, bool, bool> RankCuts()
    {
        var data = new TheoryData<string, bool, bool>();
        foreach (var function in new[] { "RANK", "DENSE_RANK", "ROW_NUMBER" })
        {
            data.Add(function, false, true);
            data.Add(function, false, false);
            data.Add(function, true, false);
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(RankCuts))]
    public void A_rank_cut_past_a_tie_group_whose_count_passes_the_range_keeps_no_later_row(string function, bool legacy, bool blocks)
    {
        // A tie group of MAX + 5 copies, then one more row: its rank is past 2^63 (RANK), or 2
        // (DENSE_RANK); ROW_NUMBER ≤ 1 keeps one copy.
        var view = $"SELECT k FROM (SELECT k, p, x, {function}() OVER (PARTITION BY p ORDER BY x) AS rn FROM t) s WHERE rn <= 1";
        (object?[], long)[] tick = [R(1, 0, 1, Max), R(2, 0, 1, 5), R(3, 0, 2, 1)];
        (object?[], long)[] expected = function == "ROW_NUMBER" ? [([1], 1)] : [([1], Max), ([2], 5)];
        var prior = PartitionedTopKStateMode.Override;
        PartitionedTopKStateMode.Override = legacy ? PartitionedTopKState.Legacy : null;
        try
        {
            AssertRows(Engine(view, blocks, tick), expected);
        }
        finally
        {
            PartitionedTopKStateMode.Override = prior;
        }

        AssertRows(Oracle(view, tick), expected);
    }

    public static TheoryData<bool, bool> CutStates() => new() { { false, true }, { false, false }, { true, false } };

    [Theory]
    [MemberData(nameof(CutStates))]
    public void A_row_number_cut_whose_position_passes_the_range_keeps_no_later_row(bool legacy, bool blocks)
    {
        // ROW_NUMBER ≤ 3 keeps the first row and two copies of the second. The count before the last
        // row is 1 + MAX + MAX = 2^64 − 1, which a wrapping count reads as −1: inside the cut.
        const string view = "SELECT k FROM (SELECT k, p, x, ROW_NUMBER() OVER (PARTITION BY p ORDER BY x) AS rn FROM t) s WHERE rn <= 3";
        (object?[], long)[] tick = [R(1, 0, 1, 1), R(2, 0, 2, Max), R(3, 0, 3, Max), R(4, 0, 4, 1)];
        (object?[], long)[] expected = [([1], 1), ([2], 2)];
        var prior = PartitionedTopKStateMode.Override;
        PartitionedTopKStateMode.Override = legacy ? PartitionedTopKState.Legacy : null;
        try
        {
            AssertRows(Engine(view, blocks, tick), expected);
        }
        finally
        {
            PartitionedTopKStateMode.Override = prior;
        }

        AssertRows(Oracle(view, tick), expected);
    }

    // ---------------------------------------------------------------------------------------------
    // Positions: a rank in the output (PartitionedRankOp, BatchPartitionedRank)

    [Fact]
    public void A_rank_past_bigint_is_an_overflow_on_the_engine_and_in_the_oracle()
    {
        const string view = "SELECT k, RANK() OVER (PARTITION BY p ORDER BY x) AS r FROM t";
        (object?[], long)[] tick = [R(1, 0, 1, Max), R(2, 0, 1, 5), R(3, 0, 2, 1)];
        Assert.Throws<OverflowException>(() => Engine(view, tick));
        Assert.Throws<OverflowException>(() => Oracle(view, tick));
    }

    [Fact]
    public void A_count_passing_the_range_after_the_last_ranked_group_raises_nothing()
    {
        // The last group's copies take the count past 2^63, but no rank is formed after it.
        const string view = "SELECT k, RANK() OVER (PARTITION BY p ORDER BY x) AS r FROM t";
        (object?[], long)[] tick = [R(1, 0, 1, 1), R(2, 0, 2, Max), R(3, 0, 2, 5)];
        (object?[], long)[] expected = [([1, 1L], 1), ([2, 2L], Max), ([3, 2L], 5)];
        AssertRows(Engine(view, tick), expected);
        AssertRows(Oracle(view, tick), expected);
    }

    // ---------------------------------------------------------------------------------------------
    // Key merges (E1): a key's weight held across ticks must fit. Two table rows that each fit
    // project to one key, so the operator's held weight passes the range at the second tick.

    // Each view with its operators' state as blocks and managed (blocks off): the managed TOP-K keeps
    // a one-row partition inline, the blocked one in the window store.
    public static TheoryData<string, bool> MergedKeyViews()
    {
        var data = new TheoryData<string, bool>();
        foreach (var view in new[]
        {
            "SELECT x FROM t ORDER BY x LIMIT 1",
            "SELECT x FROM (SELECT x, RANK() OVER (PARTITION BY p ORDER BY x) AS rn FROM t) s WHERE rn <= 1",
            "SELECT x, RANK() OVER (PARTITION BY p ORDER BY x) AS r FROM t",
            "SELECT x, MIN(x) OVER (PARTITION BY p ORDER BY x) AS m FROM t",
        })
        {
            data.Add(view, true);
            data.Add(view, false);
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(MergedKeyViews))]
    public void A_held_key_weight_past_the_range_is_an_overflow_not_a_wrap(string view, bool blocks)
    {
        Assert.Throws<OverflowException>(() => Engine(view, blocks, [R(1, 0, 5, Max)], [R(2, 0, 5, 1)]));
    }

    // ---------------------------------------------------------------------------------------------
    // The window store's partitions (OrderedPartitionStore)

    private static readonly Schema StoreRows = new([
        new SchemaColumn("v", new SqlBigintType(false)),
        new SchemaColumn("p", new SqlIntegerType(false)),
    ]);

    private static OrderedPartitionStore Store(int promoteAt) => new(
        BlockSchema.TryCreate(Schema.Empty, StoreRows)!,
        row => (long)row[0]!,
        StructuralRowComparer.Instance,
        partial: null,
        promoteAt: promoteAt,
        chunkRows: 4);

    private static (StructuralRow Key, StructuralRow Row, long Weight) S(long v, long w) => (new StructuralRow(0), new StructuralRow(v, 0), w);

    [Fact]
    public void A_small_partitions_row_past_the_range_is_an_overflow()
    {
        var store = Store(promoteAt: 8);
        store.Integrate([S(1, Max)]);
        Assert.Throws<OverflowException>(() => store.Integrate([S(1, 1)]));
    }

    [Fact]
    public void A_partition_promoted_with_a_row_past_the_range_is_an_overflow()
    {
        // The change (two rows) is past promoteAt, so the partition's rows and the change are merged
        // into chunks in one sorted pass.
        var store = Store(promoteAt: 1);
        store.Integrate([S(1, Max)]);
        Assert.Throws<OverflowException>(() => store.Integrate([S(1, 1), S(2, 1)]));
    }

    [Fact]
    public void A_large_partitions_row_past_the_range_is_an_overflow()
    {
        var store = Store(promoteAt: 1);
        store.Integrate([S(1, Max), S(2, 1)]);
        Assert.Throws<OverflowException>(() => store.Integrate([S(1, 1)]));
    }

    // #65 review: a row queued on two ticks (+MAX, +1) on top of a recorded −1 holds MAX in the cache,
    // but the flushed run holds MAX + 1 for it. A run's row must fit (a merged run, #49), so that is a
    // clean overflow when the run is built. Wrapped, the run held MIN and the error came only when a
    // read or merge summed it with the −1. A run whose sum fits reads back exactly.
    [Fact]
    public void A_cold_partitions_queued_changes_sum_exactly_when_flushed()
    {
        OrderedPartitionStore Cold() => new(
            BlockSchema.TryCreate(Schema.Empty, StoreRows)!,
            row => (long)row[0]!,
            StructuralRowComparer.Instance,
            partial: null,
            promoteAt: 8,
            chunkRows: 4,
            coldFormat: BlockSchema.TryCreate(new Schema([new SchemaColumn("k", new SqlIntegerType(false))]), StoreRows));

        // The record's first run is padded with other partitions so the trace doesn't merge it into
        // the flushed run at once: the overflow is the flushed run's own, not a later merge's.
        var past = Cold();
        past.Integrate([S(1, -1), .. Enumerable.Range(1, 20).Select(p => (new StructuralRow(p), new StructuralRow((long)p, p), 1L))]);
        past.DropCache(); // −1 into the record
        past.Integrate([S(1, Max)]);
        past.Integrate([S(1, 1)]);
        Assert.Throws<OverflowException>(past.DropCache); // the queued +MAX, +1 flush as one run

        var fits = Cold();
        fits.Integrate([S(1, Max)]);
        fits.Integrate([S(1, -2)]);
        fits.Integrate([S(1, 1)]);
        fits.DropCache(); // MAX − 2 + 1 in one run
        Assert.Equal([(1L, Max - 1)], fits.All().Select(e => ((long)e.Row[0]!, e.Weight)));
    }

    // ---------------------------------------------------------------------------------------------
    // AVG's count and the quantile sketches' counts

    [Fact]
    public void Core_avg_counts_exactly_and_raises_for_a_count_past_the_range()
    {
        var avg = new AvgAggregator<long>();
        Assert.Throws<OverflowException>(() => avg.Compute(ZSet.FromEntries([(1L, new Z64(Max)), (2L, new Z64(1))])));
        Assert.Equal(1.0, avg.Compute(ZSet.FromEntries([(1L, new Z64(Max)), (2L, new Z64(1)), (3L, new Z64(-1))])).Value, 6);
    }

    [Fact]
    public void An_ordered_quantile_sketch_holds_a_value_count_past_the_range_while_the_total_fits()
    {
        var sketch = new OrderedQuantileSketch();
        sketch.Add(5, Max);
        sketch.Add(5, 1); // value 5's count is MAX + 1
        sketch.Add(6, -1);
        Assert.Equal(Max, sketch.Count);
        Assert.Equal(5, sketch.EstimateQuantile(0.5, discrete: true));
        Assert.Equal(5, sketch.EstimateQuantile(0.5, discrete: false));
    }

    [Fact]
    public void An_ordered_quantile_sketch_raises_for_a_total_past_the_range()
    {
        var sketch = new OrderedQuantileSketch();
        sketch.Add(5, Max);
        sketch.Add(6, 1);
        Assert.Throws<OverflowException>(() => sketch.Count);
        Assert.Throws<OverflowException>(() => sketch.EstimateQuantile(0.5, discrete: true));
    }

    [Fact]
    public void A_ddsketch_holds_a_bucket_count_past_the_range_while_the_total_fits()
    {
        var sketch = new DdSketch();
        sketch.Add(5.0, Max);
        sketch.Add(5.0, 1);
        sketch.Add(6.0, -1);
        Assert.Equal(Max, sketch.Count);
        Assert.Equal(5.0, sketch.EstimateQuantile(0.5)!.Value, 5.0 * DdSketch.DefaultAlpha);

        var past = new DdSketch();
        past.Add(5.0, Max);
        past.Add(6.0, 1);
        Assert.Throws<OverflowException>(() => past.EstimateQuantile(0.5));
    }

    // #65 review: a ROW_NUMBER range ending exactly at MAX must stop there, not wrap and loop. A range
    // rank's offset (RangeRankOp) can put a row there without expanding any rows.
    [Fact]
    public async Task A_row_number_range_ending_at_the_maximum_retracts_and_stops()
    {
        var input = new Stream<ZSet<long, Z64>>(ZSet<long, Z64>.Empty);
        var output = new Stream<ZSet<(long Row, long Rank), Z64>>(ZSet<(long, long), Z64>.Empty);
        var op = new PartitionedRankOp<long, (long Row, long Rank), int>(
            input, output, _ => 0, Comparer<long>.Default, Comparer<long>.Default,
            RankFunction.RowNumber, (row, rank) => (row, rank));
        op.SetOffsets(Max - 1, Max - 1);

        ZSet<long, Z64> Delta(long row, long weight)
        {
            var b = new ZSetBuilder<long, Z64>();
            b.Add(row, new Z64(weight));
            return b.Build();
        }

        input.SetCurrent(Delta(7, 1));
        op.Step();
        Assert.Equal([((7L, Max), 1L)], output.Current.Select(e => (e.Key, e.Value.Value)));

        input.SetCurrent(Delta(7, -1));
        await Task.Run(op.Step).WaitAsync(TimeSpan.FromSeconds(30)); // a wrap loops forever
        Assert.Equal([((7L, Max), -1L)], output.Current.Select(e => (e.Key, e.Value.Value)));
    }

    // #65 review: at a total of exactly MAX, q·N rounds to 2^63 as a double; the narrowing must land
    // on the last ordinal (the maximum value), not wrap to the first.
    [Fact]
    public void An_ordered_quantile_sketch_with_a_total_of_max_gives_the_maximum_at_one()
    {
        var sketch = new OrderedQuantileSketch();
        sketch.Add(5, Max - 1);
        sketch.Add(6, 1);
        Assert.Equal(Max, sketch.Count);
        Assert.Equal(6, sketch.EstimateQuantile(1.0, discrete: true));
        Assert.Equal(6, sketch.EstimateQuantile(1.0, discrete: false));
        Assert.Equal(5, sketch.EstimateQuantile(0.0, discrete: true));
        Assert.Equal(5, sketch.EstimateQuantile(0.0, discrete: false));
    }

    // #65 review: a total below MIN is past the range too, not an empty sketch.
    [Fact]
    public void An_ordered_quantile_sketch_raises_for_a_total_below_the_range()
    {
        var sketch = new OrderedQuantileSketch();
        sketch.Add(5, long.MinValue);
        sketch.Add(6, -1);
        Assert.Throws<OverflowException>(() => sketch.EstimateQuantile(0.5, discrete: true));
        Assert.Throws<OverflowException>(() => sketch.EstimateQuantile(0.5, discrete: false));
    }

    [Fact]
    public void A_ddsketch_raises_for_a_total_below_the_range()
    {
        var sketch = new DdSketch();
        sketch.Add(5.0, long.MinValue);
        sketch.Add(6.0, -1);
        Assert.Throws<OverflowException>(() => sketch.EstimateQuantile(0.5));
    }
}
