// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using CsCheck;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.EndToEnd;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>
/// The inner join with block-held traces (<c>DBSPNET_TRACE_BLOCKS=join</c>,
/// docs/design-flat-trace-state.md §3) end to end. A blocked circuit, with tiny freeze thresholds
/// and blocks so every tick exercises runs and merges, must match the batch evaluator over random
/// queries and ±1 streams, and must match its managed twin tick by tick over a string-heavy join
/// with deletes. The compiler must also engage it only where it applies.
/// <para>A single query compiles typed when it can, and typed traces are out of scope, so these
/// tests force the structural path: with <c>ShareArrangements</c> (which turns the typed path off;
/// a join with no shared arrangement stays an ordinary structural join) or with the emitted-row
/// codec (which also exercises the non-default output row builder).</para>
/// </summary>
public class BlockedJoinTests
{
    private static CompiledQuery Structural(LogicalPlan optimized, bool emitted) => emitted
        ? PlanToCircuit.Compile(optimized, CompileOptions.Default, EmittedEqualityCodec.Instance)
        : PlanToCircuit.Compile(optimized, options: CompileOptions.Default with { ShareArrangements = true });

    private static CompiledQuery Compile(IEnumerable<string> ddl, string sql, bool emitted = false)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var d in ddl)
        {
            resolver.Resolve(Parser.ParseStatement(d));
        }

        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
        return Structural(PlanOptimizer.Optimize(plan), emitted);
    }

    private static int Blocked(CompiledQuery q) => q.Circuit.Operators.OfType<BlockedJoinOp>().Count();

    private static int BlockedOuter(CompiledQuery q) =>
        q.Circuit.Operators.OfType<IncrementalLeftJoinOp<StructuralRow, StructuralRow, StructuralRow, StructuralRow, Z64>>().Count(o => o.IsBlocked)
        + q.Circuit.Operators.OfType<IncrementalFullJoinOp<StructuralRow, StructuralRow, StructuralRow, StructuralRow, Z64>>().Count(o => o.IsBlocked);

    [Fact]
    public void RandomQuery_BlockedCircuitEqualsBatch()
    {
        Gen.Select(RandomQuery.GenQuery, RandomQuery.GenTicks, Gen.Int[1, 6], Gen.Int[1, 4], Gen.Bool)
            .Sample((sql, ticks, freeze, block, emitted) => CheckOne(sql, ticks, freeze, block, emitted), iter: 1500, threads: 1);
        Assert.True(_engaged >= 100, $"only {_engaged} of 1500 random queries compiled a blocked join");
        Assert.True(_engagedOuter >= 50, $"only {_engagedOuter} of 1500 random queries compiled a blocked outer join");
        Assert.True(_engagedAggregate >= 100, $"only {_engagedAggregate} of 1500 random queries compiled a blocked aggregate");
        // The queries are unseeded, so each count varies from run to run: a floor must sit far below
        // its mean. DISTINCT's is about 193 (9 of GenQuery's 70 or so templates), with a standard
        // deviation of 13; a floor of 150 would fail about once in 3,600 runs (#233).
        Assert.True(_engagedDistinct >= 100, $"only {_engagedDistinct} of 1500 random queries compiled a blocked DISTINCT");
    }

    private static int _engaged;
    private static int _engagedOuter;
    private static int _engagedAggregate;
    private static int _engagedDistinct;

    private static bool CheckOne(string sql, IReadOnlyList<IReadOnlyList<InputEvent>> ticks, int freeze, int block, bool emitted)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var ddl in RandomQuery.FixedDdl)
        {
            resolver.Resolve(Parser.ParseStatement(ddl));
        }

        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
        ZSet<StructuralRow, Z64> accumulated;
        using (TraceBlocksMode.Use(join: true, freezeEntries: freeze, blockEntries: block))
        {
            var compiled = Structural(PlanOptimizer.Optimize(plan), emitted);
            _engaged += Blocked(compiled) > 0 ? 1 : 0;
            _engagedOuter += BlockedOuter(compiled) > 0 ? 1 : 0;
            _engagedDistinct += compiled.Circuit.Operators.OfType<DistinctOp<StructuralRow, Z64>>().Any(o => o.IsBlocked) ? 1 : 0;
            _engagedAggregate += compiled.Circuit.Operators.OfType<IncrementalAggregateOp<StructuralRow, StructuralRow, StructuralRow>>().Any(o => o.IsBlocked) ? 1 : 0;
            accumulated = IncrementalOracle.RunAndAccumulate(
                compiled,
                [.. ticks.Select(t => (IReadOnlyList<InputEvent>)[.. t.Where(e => compiled.Inputs.ContainsKey(e.Table))])]);
        }

        var tableStates = new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal);
        foreach (var ddl in RandomQuery.FixedDdl)
        {
            var open = ddl.IndexOf('(', StringComparison.Ordinal);
            var name = ddl["CREATE TABLE ".Length..open].Trim();
            tableStates[name] = IncrementalOracle.NetTable(ticks.SelectMany(t => t), name);
        }

        var batch = BatchPlanEvaluator.Evaluate(plan, new BatchEvalContext(tableStates, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>()));
        if (RandomQuery.OutsideNullableSumDomain(sql, ticks.SelectMany(t => t)) || accumulated.Equals(batch))
        {
            return true;
        }

        Console.Error.WriteLine($"SQL (blocked, freeze={freeze}, block={block}, emitted={emitted}): {sql}");
        Console.Error.WriteLine("accumulated: " + accumulated);
        Console.Error.WriteLine("batch:       " + batch);
        return false;
    }

    // Semi-joins (IN / EXISTS, plain and anti) and outer joins with a residual: blocked too, the
    // semi-joins storing each row once (docs/design-flat-trace-state.md §3.26), the outer joins in
    // the outer-join operator (§3.30).
    private static readonly string[] SemiAndResidualQueries =
    [
        "SELECT k, v FROM t WHERE v IN (SELECT v FROM u)",
        "SELECT k, v FROM n WHERE v IN (SELECT v FROM t)",
        "SELECT k, v FROM t WHERE v NOT IN (SELECT v FROM u)",
        "SELECT k, v FROM t WHERE v IN (SELECT v FROM u WHERE u.k = t.k)",
        "SELECT k, v FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
        "SELECT k, v FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k AND u.v > 2)",
        "SELECT a.k, a.v, b.v FROM t a LEFT JOIN u b ON a.k = b.k AND a.v > b.v",
        "SELECT a.k, a.v, b.v FROM n a LEFT JOIN t b ON a.k = b.k AND b.v BETWEEN a.v AND a.v + 2",
        "SELECT a.k, a.v, b.v FROM t a RIGHT JOIN n b ON a.k = b.k AND a.v <> b.v",
        "SELECT a.k, a.v, b.k, b.v FROM t a FULL JOIN u b ON a.k = b.k AND a.v > b.v + 1",
    ];

    [Fact]
    public void SemiJoinsAndResidualOuterJoins_BlockedEqualsBatch()
    {
        Gen.Select(Gen.Int[0, SemiAndResidualQueries.Length - 1], RandomQuery.GenTicks, Gen.Int[1, 6], Gen.Int[1, 4], Gen.Bool)
            .Sample((q, ticks, freeze, block, emitted) =>
            {
                using (TraceBlocksMode.Use(join: true, freezeEntries: freeze, blockEntries: block))
                {
                    // Semi-joins compile a blocked inner join; residual outer joins a blocked outer join (§3.30).
                    var compiled = Compile(RandomQuery.FixedDdl, SemiAndResidualQueries[q], emitted);
                    Assert.True(Blocked(compiled) + BlockedOuter(compiled) > 0, SemiAndResidualQueries[q]);
                }

                return CheckOne(SemiAndResidualQueries[q], ticks, freeze, block, emitted);
            }, iter: 600, threads: 1);
    }

    private static readonly string[] WideDdl =
    [
        "CREATE TABLE a (k INT NOT NULL, s VARCHAR, d DOUBLE, dt DATE, x BIGINT)",
        "CREATE TABLE b (k INT NOT NULL, name VARCHAR, amt DECIMAL(10, 2), flag BOOLEAN)",
    ];

    private const string WideJoin = "SELECT a.k, a.s, a.d, a.dt, a.x, b.name, b.amt, b.flag FROM a JOIN b ON a.k = b.k AND a.s = b.name";

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public void WideStringJoin_MatchesTheManagedTwin_EveryTick(int seed)
    {
        var rnd = new Random(seed);
        CompiledQuery blocked;
        using (TraceBlocksMode.Use(join: true, freezeEntries: 1 + rnd.Next(20), blockEntries: 1 + rnd.Next(6)))
        {
            blocked = Compile(WideDdl, WideJoin, emitted: seed % 2 == 0);
        }

        CompiledQuery managed;
        using (TraceBlocksMode.Use(join: false))
        {
            managed = Compile(WideDdl, WideJoin, emitted: seed % 2 == 0);
        }

        Assert.Equal(1, Blocked(blocked));
        Assert.Equal(0, Blocked(managed));
        string?[] names = [null, "", "x", "é", "日本語", "long name value"];
        var liveA = new List<object?[]>();
        var liveB = new List<object?[]>();
        for (var tick = 0; tick < 60; tick++)
        {
            for (var n = rnd.Next(0, 12); n > 0; n--)
            {
                var deleting = liveA.Count > 0 && rnd.Next(4) == 0;
                var row = deleting
                    ? liveA[rnd.Next(liveA.Count)]
                    : [rnd.Next(6), names[rnd.Next(names.Length)], rnd.Next(4) == 0 ? null : rnd.Next(3) / 2.0, rnd.Next(3) == 0 ? null : new Date32(18_000 + rnd.Next(3)), (long)rnd.Next(100)];
                foreach (var q in new[] { blocked, managed })
                {
                    if (deleting)
                    {
                        q.Table("a").Delete(row);
                    }
                    else
                    {
                        q.Table("a").Insert(row);
                    }
                }

                if (deleting)
                {
                    liveA.Remove(row);
                }
                else
                {
                    liveA.Add(row);
                }
            }

            for (var n = rnd.Next(0, 8); n > 0; n--)
            {
                var deleting = liveB.Count > 0 && rnd.Next(4) == 0;
                var row = deleting
                    ? liveB[rnd.Next(liveB.Count)]
                    : [rnd.Next(6), names[rnd.Next(names.Length)], rnd.Next(3) == 0 ? null : (rnd.Next(1000) / 100.0).ToString("0.00", System.Globalization.CultureInfo.InvariantCulture), rnd.Next(3) == 0 ? null : rnd.Next(2) == 0];
                foreach (var q in new[] { blocked, managed })
                {
                    if (deleting)
                    {
                        q.Table("b").Delete(row);
                    }
                    else
                    {
                        q.Table("b").Insert(row);
                    }
                }

                if (deleting)
                {
                    liveB.Remove(row);
                }
                else
                {
                    liveB.Add(row);
                }
            }

            blocked.Step();
            managed.Step();
            Assert.Equal(managed.Current, blocked.Current);
        }

        var op = blocked.Circuit.Operators.OfType<BlockedJoinOp>().Single();
        Assert.True(op.LeftTrace.RunEntries.Count + op.RightTrace.RunEntries.Count > 0, "the traces never froze");
    }

    private static readonly string[] ScdDdl =
    [
        "CREATE TABLE f (k INT NOT NULL, ts BIGINT NOT NULL, s VARCHAR)",
        "CREATE TABLE d (k INT NOT NULL, lo BIGINT NOT NULL, hi BIGINT NOT NULL, name VARCHAR)",
    ];

    // The temporal-SCD shape (broker_performance): an equi-key plus a range residual spanning both
    // sides, so most candidate pairs are rejected.
    private const string ScdJoin = "SELECT f.k, f.ts, f.s, d.name FROM f JOIN d ON f.k = d.k AND f.ts BETWEEN d.lo AND d.hi";

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public void ResidualJoin_MatchesTheManagedTwin_EveryTick(int seed)
    {
        var rnd = new Random(seed);
        CompiledQuery blocked;
        using (TraceBlocksMode.Use(join: true, freezeEntries: 1 + rnd.Next(20), blockEntries: 1 + rnd.Next(6)))
        {
            blocked = Compile(ScdDdl, ScdJoin, emitted: seed % 2 == 0);
        }

        CompiledQuery managed;
        using (TraceBlocksMode.Use(join: false))
        {
            managed = Compile(ScdDdl, ScdJoin, emitted: seed % 2 == 0);
        }

        Assert.Equal(1, Blocked(blocked));
        var liveF = new List<object?[]>();
        var liveD = new List<object?[]>();
        void Push(string table, List<object?[]> live, Func<object?[]> make)
        {
            var deleting = live.Count > 0 && rnd.Next(4) == 0;
            var row = deleting ? live[rnd.Next(live.Count)] : make();
            foreach (var q in new[] { blocked, managed })
            {
                if (deleting)
                {
                    q.Table(table).Delete(row);
                }
                else
                {
                    q.Table(table).Insert(row);
                }
            }

            if (deleting)
            {
                live.Remove(row);
            }
            else
            {
                live.Add(row);
            }
        }

        for (var tick = 0; tick < 60; tick++)
        {
            for (var n = rnd.Next(0, 15); n > 0; n--)
            {
                Push("f", liveF, () => [rnd.Next(4), (long)rnd.Next(100), rnd.Next(3) == 0 ? null : "s" + rnd.Next(5)]);
            }

            for (var n = rnd.Next(0, 4); n > 0; n--)
            {
                Push("d", liveD, () =>
                {
                    var lo = (long)rnd.Next(100);
                    return [rnd.Next(4), lo, lo + rnd.Next(30), rnd.Next(3) == 0 ? null : "n" + rnd.Next(3)];
                });
            }

            blocked.Step();
            managed.Step();
            Assert.Equal(managed.Current, blocked.Current);
        }
    }

    public static TheoryData<string, int> OuterCases()
    {
        var data = new TheoryData<string, int>();
        foreach (var kind in new[] { "LEFT", "RIGHT", "FULL OUTER" })
        {
            foreach (var seed in new[] { 1, 2, 3, 4 })
            {
                data.Add(kind, seed);
            }
        }

        return data;
    }

    // Outer joins read consolidated old groups to decide match presence: deletes make keys gain and
    // lose matches across ticks, and key 0 is a giant group, so groups span levels and blocks.
    [Theory]
    [MemberData(nameof(OuterCases))]
    public void OuterJoin_MatchesTheManagedTwin_EveryTick(string kind, int seed)
    {
        var sql = $"SELECT a.k, a.s, a.d, b.name, b.flag FROM a {kind} JOIN b ON a.k = b.k";
        var rnd = new Random(seed);
        CompiledQuery blocked;
        using (TraceBlocksMode.Use(join: true, freezeEntries: 1 + rnd.Next(20), blockEntries: 1 + rnd.Next(6)))
        {
            blocked = Compile(WideDdl, sql, emitted: seed % 2 == 0);
        }

        CompiledQuery managed;
        using (TraceBlocksMode.Use(join: false))
        {
            managed = Compile(WideDdl, sql, emitted: seed % 2 == 0);
        }

        Assert.Equal(1, BlockedOuter(blocked));
        Assert.Equal(0, BlockedOuter(managed));
        string?[] names = [null, "", "x", "é", "日本語"];
        var liveA = new List<object?[]>();
        var liveB = new List<object?[]>();
        void Push(string table, List<object?[]> live, Func<object?[]> make, int deleteOneIn)
        {
            var deleting = live.Count > 0 && rnd.Next(deleteOneIn) == 0;
            var row = deleting ? live[rnd.Next(live.Count)] : make();
            foreach (var q in new[] { blocked, managed })
            {
                if (deleting)
                {
                    q.Table(table).Delete(row);
                }
                else
                {
                    q.Table(table).Insert(row);
                }
            }

            if (deleting)
            {
                live.Remove(row);
            }
            else
            {
                live.Add(row);
            }
        }

        for (var tick = 0; tick < 60; tick++)
        {
            for (var n = rnd.Next(0, 12); n > 0; n--)
            {
                Push("a", liveA, () => [rnd.Next(4) == 0 ? 0 : rnd.Next(1, 8), names[rnd.Next(names.Length)], rnd.Next(4) == 0 ? null : rnd.Next(3) / 2.0, null, (long)rnd.Next(100)], 4);
            }

            for (var n = rnd.Next(0, 4); n > 0; n--)
            {
                Push("b", liveB, () => [rnd.Next(0, 8), names[rnd.Next(names.Length)], null, rnd.Next(3) == 0 ? null : rnd.Next(2) == 0], 2);
            }

            blocked.Step();
            managed.Step();
            Assert.Equal(managed.Current, blocked.Current);
            if (tick % 7 == 6)
            {
                blocked.Step(); // an idle tick: the blocked traces freeze
                managed.Step();
                Assert.Equal(managed.Current, blocked.Current);
            }
        }
    }

    private static readonly string[] FanInDdl =
    [
        "CREATE TABLE f (k INT NOT NULL, id BIGINT NOT NULL, s VARCHAR)",
        "CREATE TABLE d (k INT NOT NULL, amt BIGINT NOT NULL, name VARCHAR)",
    ];

    // One block entry matching many delta rows, on each side of the join, with and without a
    // residual: the output equals the managed twin's, and the entry is decoded once, so every output
    // row it joins shares its boxed cells (design-tpcdi-batch1 §8c cut 2). Decoding per row would
    // box fresh cells for each output row.
    [Theory]
    [InlineData("SELECT f.id, f.s, d.amt, d.name FROM f JOIN d ON f.k = d.k")]
    [InlineData("SELECT f.id, f.s, d.amt, d.name FROM f JOIN d ON f.k = d.k AND f.id < d.amt")]
    public void BlockEntry_MatchingManyDeltaRows_IsDecodedOnce(string sql)
    {
        // The output delta must stay managed for its rows' cells to be observable: a spilled delta
        // (the forced suites) decodes them again on read.
        using var noStepSpill = SpillSettings.UseStepSpill(null);
        CompiledQuery blocked;
        using (TraceBlocksMode.Use(join: true, freezeEntries: 1, blockEntries: 4))
        {
            blocked = Compile(FanInDdl, sql);
        }

        CompiledQuery managed;
        using (TraceBlocksMode.Use(join: false))
        {
            managed = Compile(FanInDdl, sql);
        }

        Assert.Equal(1, Blocked(blocked));
        var op = blocked.Circuit.Operators.OfType<BlockedJoinOp>().Single();
        const int FanIn = 40;

        void Step()
        {
            blocked.Step();
            managed.Step();
            Assert.Equal(managed.Current, blocked.Current);
        }

        // Tick 1: the dimension side, frozen into blocks.
        foreach (var q in new[] { blocked, managed })
        {
            q.Table("d").Insert([1, 1_000L, "dimension name"]);
            q.Table("d").Insert([2, 2_000L, "other"]);
        }

        Step();
        Assert.True(op.RightTrace.RunEntries.Count > 0, "the right trace never froze");

        // Tick 2: many fact rows on one key probe the right trace's single block entry for it.
        foreach (var q in new[] { blocked, managed })
        {
            for (var i = 0; i < FanIn; i++)
            {
                q.Table("f").Insert([1, (long)i, "fact " + i]);
            }
        }

        Step();
        var rows = blocked.Current.Select(e => e.Key).ToList();
        Assert.Equal(FanIn, rows.Count);
        Assert.All(rows, r => Assert.Same(rows[0][2], r[2]));
        Assert.All(rows, r => Assert.Same(rows[0][3], r[3]));
        Assert.True(op.LeftTrace.RunEntries.Count > 0, "the left trace never froze");

        // Tick 3: many dimension rows on one key probe the left trace's block entries: each fact
        // entry is shared by the rows it joins.
        foreach (var q in new[] { blocked, managed })
        {
            for (var i = 0; i < FanIn; i++)
            {
                q.Table("d").Insert([1, 10_000L + i, "dim " + i]);
            }
        }

        Step();
        var byFact = blocked.Current.Select(e => e.Key).GroupBy(r => (long)r[0]!).ToList();
        Assert.Equal(FanIn, byFact.Count);
        foreach (var group in byFact)
        {
            var g = group.ToList();
            Assert.Equal(FanIn, g.Count);
            Assert.All(g, r => Assert.Same(g[0][0], r[0]));
            Assert.All(g, r => Assert.Same(g[0][1], r[1]));
        }
    }

    [Fact]
    public void Compiler_EngagesBlocks_ForAStructuralInnerJoin_WithOrWithoutResidual()
    {
        string[] ddl = ["CREATE TABLE t (k INT NOT NULL, v INT NOT NULL)", "CREATE TABLE u (k INT NOT NULL, v INT NOT NULL)"];
        using (TraceBlocksMode.Use(join: true))
        {
            Assert.Equal(1, Blocked(Compile(ddl, "SELECT t.v, u.v FROM t JOIN u ON t.k = u.k")));
            Assert.Equal(1, Blocked(Compile(ddl, "SELECT t.v, u.v FROM t JOIN u ON t.k = u.k AND t.v < u.v")));
            Assert.Equal(1, BlockedOuter(Compile(ddl, "SELECT t.v, u.v FROM t LEFT JOIN u ON t.k = u.k")));
            Assert.Equal(1, BlockedOuter(Compile(ddl, "SELECT t.v, u.v FROM t FULL OUTER JOIN u ON t.k = u.k")));
        }

        using (TraceBlocksMode.Use(join: false))
        {
            Assert.Equal(0, Blocked(Compile(ddl, "SELECT t.v, u.v FROM t JOIN u ON t.k = u.k")));
        }
    }
}
