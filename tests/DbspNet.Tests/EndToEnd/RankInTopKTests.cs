// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using CsCheck;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Tests.Persistence;

namespace DbspNet.Tests.EndToEnd;

/// <summary>
/// A rank read beside its cut (<c>rn &lt;= k</c>, k &gt; 1) comes from the TOP-K itself (issue #159,
/// <see cref="RankInTopKMode"/>). Each tick's output is that of the two operators it replaces, and the
/// integrated output that of a batch recompute: managed, blocked and sliced state, serial and parallel.
/// And the plans that keep two operators do.
/// </summary>
public class RankInTopKTests : IDisposable
{
    private const string Ddl = "CREATE TABLE w (g INT, h VARCHAR, v INT, id INT NOT NULL)";

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dbspnet-rankintopk-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_dir))
        {
            TestDirectory.Delete(_dir);
        }

        GC.SuppressFinalize(this);
    }

    internal sealed record Spec(string Function, int K, string Partition, string Order)
    {
        public string Sql =>
            $"SELECT * FROM (SELECT g, h, v, id, {Function}() OVER " +
            $"({(Partition.Length == 0 ? "" : "PARTITION BY " + Partition + " ")}ORDER BY {Order}) AS rn FROM w) s WHERE rn <= {K}";
    }

    private static readonly Gen<Spec> GenSpec =
        Gen.Select(
                Gen.OneOfConst("ROW_NUMBER", "RANK", "DENSE_RANK"), Gen.OneOfConst(2, 3, 5, 40),
                Gen.OneOfConst("g", "g, h", "h", ""), Gen.OneOfConst("v DESC", "v", "v NULLS FIRST", "v DESC, id", "v + id"))
            .Select(p => new Spec(p.Item1, p.Item2, p.Item3, p.Item4));

    // Few values, so ties and duplicate rows are common, and more inserts than deletes, so partitions pass
    // PartitionedTopKCompactOp.SmallMax and shrink again.
    private static readonly Gen<(object?[] Row, long Weight)[][]> GenTicks =
        Gen.Select(
                Gen.Int[0, 2].Select(i => i == 2 ? null : (object?)i),
                Gen.OneOfConst("a", "b"),
                Gen.Int[0, 5].Select(i => i == 5 ? null : (object?)i),
                Gen.Int[0, 5],
                Gen.OneOfConst(1L, 1L, 2L, -1L))
            .Select(p => (new object?[] { p.Item1, p.Item2, p.Item3, p.Item4 }, p.Item5))
            .Array[0, 40].Array[1, 8];

    private static LogicalPlan Plan(string sql)
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(Ddl));
        return PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query);
    }

    private static T With<T>(bool fused, Func<T> compile)
    {
        RankInTopKMode.Enabled = fused;
        try
        {
            return compile();
        }
        finally
        {
            RankInTopKMode.Reset();
        }
    }

    private static CompiledQuery Serial(LogicalPlan plan, bool fused = true, ISqlSnapshotCodecs? codecs = null) =>
        With(fused, () => PlanToCircuit.Compile(plan, codecs));

    private static ParallelStructuralCompiledQuery Parallel(LogicalPlan plan, int workers) => With(true, () =>
    {
        Assert.True(PlanToCircuit.TryCompileParallel(plan, workers, out var q));
        return q!;
    });

    private static List<PartitionedTopKCompactOp<StructuralRow, StructuralRow>> TopKs(RootCircuit c) =>
        [.. c.Operators.OfType<PartitionedTopKCompactOp<StructuralRow, StructuralRow>>()];

    private static int Ranks(RootCircuit c) => c.Operators.Count(o =>
        o.GetType().Name.StartsWith("PartitionedRankOp", StringComparison.Ordinal)
        || o.GetType().Name.StartsWith("RangeRankOp", StringComparison.Ordinal));

    private static void AssertFused(RootCircuit c)
    {
        Assert.True(Assert.Single(TopKs(c)).EmitsRank);
        Assert.Equal(0, Ranks(c));
    }

    private static void AssertTwoOperators(RootCircuit c)
    {
        Assert.Equal(1, Ranks(c));
        Assert.All(TopKs(c), op => Assert.False(op.EmitsRank));
    }

    [Fact]
    public void Random_query_equals_two_operators_and_a_batch_recompute_on_every_tick() =>
        Gen.Select(GenSpec, GenTicks).Sample(Check, iter: 300);

    private static void Check(Spec spec, (object?[] Row, long Weight)[][] ticks)
    {
        // The block formats are installed by the persistence assembly's module initializer.
        RuntimeHelpers.RunModuleConstructor(typeof(Snapshot).Module.ModuleHandle);
        var plan = Plan(spec.Sql);
        var two = Serial(plan, fused: false);
        AssertTwoOperators(two.Circuit);

        CompiledQuery managed, blocked, sliced;
        using (TraceBlocksMode.Use(join: false, window: false))
        {
            managed = Serial(plan);
        }

        using (TraceBlocksMode.Use(join: true, freezeEntries: 3, blockEntries: 2, window: true))
        using (SpillSettings.UseWindowWriteBack(0))
        {
            blocked = Serial(plan);
            using (SpillSettings.UseStepSpill(0, 7))
            {
                sliced = Serial(plan);
            }
        }

        AssertFused(managed.Circuit);
        AssertFused(blocked.Circuit);
        AssertFused(sliced.Circuit);
        Assert.False(TopKs(managed.Circuit)[0].IsBlocked);
        Assert.Equal(spec.Partition.Length > 0, TopKs(blocked.Circuit)[0].IsBlocked);

        using var w3 = Parallel(plan, 3);
        Assert.All(w3.Circuit.Replicas, AssertFused);

        var input = ZSet<StructuralRow, Z64>.Empty;
        var output = ZSet<StructuralRow, Z64>.Empty;
        foreach (var tick in ticks)
        {
            foreach (var q in new[] { two, managed, blocked })
            {
                q.Table("w").Push(tick);
                q.Step();
            }

            using (SpillSettings.UseStepSpill(0, 7))
            {
                sliced.Table("w").Push(tick);
                sliced.Step();
            }

            w3.Table("w").Push(tick);
            w3.Step();

            AssertSame(two.Current, managed.Current, "managed");
            AssertSame(two.Current, blocked.Current, "blocked");
            AssertSame(two.Current, sliced.Current, "sliced");
            AssertSame(two.Current, w3.Current, "w3");

            input = Sum(input, tick.Select(e => KeyValuePair.Create(new StructuralRow((object?[])e.Row.Clone()), new Z64(e.Weight))));
            output = Sum(output, managed.Current);
            var tables = new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal) { ["w"] = input };

            // By value: these inputs skip the ingest that turns a string into the engine's own.
            var batch = BatchPlanEvaluator.Evaluate(plan, new BatchEvalContext(tables, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>()));
            Assert.Equal(Text(batch), Text(output));
        }
    }

    // As Z-sets: Assert.Equal would compare them in enumeration order.
    private static void AssertSame(ZSet<StructuralRow, Z64> expected, ZSet<StructuralRow, Z64> actual, string what) =>
        Assert.True(expected.Equals(actual), $"{what}: expected {Text(expected)}; got {Text(actual)}");

    private static string Text(ZSet<StructuralRow, Z64> z) =>
        string.Join(", ", z.Select(e => $"({string.Join("|", e.Key.ToArray())})#{e.Value.Value}").Order(StringComparer.Ordinal));

    private static ZSet<StructuralRow, Z64> Sum(
        ZSet<StructuralRow, Z64> state, IEnumerable<KeyValuePair<StructuralRow, Z64>> delta)
    {
        var b = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (row, weight) in state.Concat(delta))
        {
            b.Add(row, weight);
        }

        return b.Build();
    }

    // One exchange, not one for the cut and another for the rank.
    [Fact]
    public void Parallel_exchanges_the_rows_once()
    {
        static int Exchanges(ParallelStructuralCompiledQuery q) =>
            q.Circuit.Replicas[0].Operators.Count(o => o.GetType().Name.Contains("Exchange", StringComparison.Ordinal));

        using var ranked = Parallel(Plan(new Spec("RANK", 3, "g", "v").Sql), 4);
        using var cut = Parallel(Plan(new Spec("RANK", 3, "g", "v").Sql.Replace("SELECT * FROM", "SELECT g, h, v, id FROM", StringComparison.Ordinal)), 4);
        Assert.Equal(1, Exchanges(cut));
        Assert.Equal(1, Exchanges(ranked));
    }

    // ---- Plans that keep two operators ----

    private static LogicalPlan Replace(LogicalPlan plan, Func<PartitionedRankPlan, LogicalPlan> with) => plan switch
    {
        PartitionedRankPlan r => with(r),
        ProjectPlan p => p with { Input = Replace(p.Input, with) },
        _ => throw new InvalidOperationException(plan.GetType().Name),
    };

    [Fact]
    public void A_rank_unlike_the_cut_keeps_its_operator()
    {
        var plan = Plan(new Spec("RANK", 3, "g", "v").Sql);
        AssertFused(Serial(plan).Circuit);
        AssertTwoOperators(Serial(Replace(plan, r => r with { Function = RankFunction.DenseRank })).Circuit);
        AssertTwoOperators(Serial(Replace(plan, r => r with { PartitionKeys = [] })).Circuit);
        AssertTwoOperators(Serial(Replace(plan, r => r with
        {
            SortKeys = [r.SortKeys[0] with { Descending = !r.SortKeys[0].Descending }],
        })).Circuit);
    }

    [Fact]
    public void A_cut_with_another_consumer_keeps_its_rows_and_its_one_state()
    {
        // The TOP-K's rows with the rank, and the same TOP-K's rows without it.
        var ranked = Plan(new Spec("ROW_NUMBER", 2, "g", "v").Sql);
        LogicalPlan? cut = null;
        Replace(ranked, r => cut = r.Input);
        ProjectPlan Ids(LogicalPlan input) => new(
            input,
            [new ProjectionItem(new ResolvedColumn(3, input.Schema[3].Type), "id")],
            new Schema([new SchemaColumn("id", input.Schema[3].Type)]));
        LogicalPlan Union(bool rankFirst) => rankFirst
            ? new UnionAllPlan([Ids(ranked), Ids(cut!)], Ids(cut!).Schema)
            : new UnionAllPlan([Ids(cut!), Ids(ranked)], Ids(cut!).Schema);

        foreach (var rankFirst in new[] { true, false })
        {
            var q = Serial(Union(rankFirst));
            Assert.Single(TopKs(q.Circuit));
            AssertTwoOperators(q.Circuit);
            q.Table("w").Insert(1, "a", 1, 10);
            q.Table("w").Insert(1, "a", 2, 20);
            q.Table("w").Insert(1, "a", 3, 30);
            q.Step();
            Assert.Equal(2, q.Current.Count);
            Assert.Equal(2, q.WeightOf(10).Value);
            Assert.Equal(2, q.WeightOf(20).Value);
        }
    }

    [Fact]
    public void Legacy_state_keeps_two_operators()
    {
        PartitionedTopKStateMode.Override = PartitionedTopKState.Legacy;
        try
        {
            AssertTwoOperators(Serial(Plan(new Spec("ROW_NUMBER", 2, "g", "v").Sql)).Circuit);
        }
        finally
        {
            PartitionedTopKStateMode.Override = null;
        }
    }

    // ---- Snapshot ----

    // The rows below the cut come back too: retracting the first promotes one the restored circuit never
    // emitted, and moves the rank of every row between.
    [Fact]
    public async Task Restored_state_promotes_and_renumbers()
    {
        var plan = Plan(new Spec("ROW_NUMBER", 2, "g", "v DESC").Sql);
        var producer = Serial(plan, codecs: ArrowSqlSnapshotCodecs.Instance);
        AssertFused(producer.Circuit);
        producer.Table("w").Insert(1, "a", 100, 1);
        producer.Table("w").Insert(1, "a", 90, 2);
        producer.Table("w").Insert(1, "a", 80, 3);
        producer.Table("w").Insert(2, "a", 50, 4);
        producer.Step();
        await Snapshot.WriteAsync(producer.Circuit, _dir);

        var consumer = Serial(plan, codecs: ArrowSqlSnapshotCodecs.Instance);
        await Snapshot.ReadAsync(consumer.Circuit, _dir);
        consumer.Table("w").Delete(1, "a", 100, 1);
        consumer.Step();

        Assert.Equal(4, consumer.Current.Count);
        Assert.Equal(-1, consumer.WeightOf(1, "a", 100, 1, 1L).Value);
        Assert.Equal(-1, consumer.WeightOf(1, "a", 90, 2, 2L).Value);
        Assert.Equal(1, consumer.WeightOf(1, "a", 90, 2, 1L).Value);
        Assert.Equal(1, consumer.WeightOf(1, "a", 80, 3, 2L).Value);
    }
}
