// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using CsCheck;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.EndToEnd;
using StepPath = DbspNet.Tests.Sql.OuterJoinLatenessTests.StepPath;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Operators other than the outer join (<see cref="OuterJoinLatenessTests"/>) that change output rows
/// of an old key (#131): a window, a semi- or anti-join, EXCEPT, a scalar subquery, and a temporal
/// filter as its clock moves. A GROUP BY over a <c>LATENESS</c> column above one must keep the groups
/// such a change can still reach. No row in the fixed cases is late, so the answer is the batch
/// evaluation over every row; the property test leaves the late rows out of the batch.
/// </summary>
public class OldKeyLatenessTests
{
    private static string[] Ddl(int lateness, bool otherLate = true) =>
    [
        $"CREATE TABLE a (ts BIGINT NOT NULL LATENESS {lateness}, v INT NOT NULL)",
        $"CREATE TABLE r (t BIGINT NOT NULL{(otherLate ? $" LATENESS {lateness}" : "")}, w INT NOT NULL)",
    ];

    private static InputEvent A(long ts, int v) => new("a", [ts, v], 1);

    private static InputEvent R(long t, int w, long weight = 1) => new("r", [t, w], weight);

    // The window cases: the row at 101 joins the partition of the row at 1.
    private static readonly InputEvent[][] Window = [[A(1, 0)], [A(100, 1)], [A(101, 0)]];

    // a moves on to 100 (frontier 98); then r gains, or loses, a row of key 1.
    private static readonly InputEvent[][] Comes = [[A(1, 0), R(0, 5)], [A(100, 0)], [R(1, 0)]];
    private static readonly InputEvent[][] Goes = [[A(1, 0), R(1, 0)], [A(100, 0)], [R(1, 0, -1)]];

    private static string OverWindow(string call) =>
        $"WITH x AS (SELECT ts, {call} AS n FROM a) SELECT ts, COUNT(*) AS c, SUM(n) AS s FROM x GROUP BY ts";

    private static string Where(string predicate) => $"SELECT ts, COUNT(*) AS c FROM a WHERE {predicate} GROUP BY ts";

    private static string OverScalar(string scalar) =>
        $"SELECT ts, m, COUNT(*) AS c FROM (SELECT ts, {scalar} AS m FROM a) x GROUP BY ts, m";

    private static readonly (string Name, string Sql, InputEvent[][] Ticks)[] Shapes =
    [
        ("LEAD", OverWindow("LEAD(ts) OVER (PARTITION BY v ORDER BY ts)"), Window),
        ("LAG, descending", OverWindow("LAG(ts) OVER (PARTITION BY v ORDER BY ts DESC)"), Window),
        ("LAG, ordered by another column", OverWindow("LAG(ts) OVER (ORDER BY v)"), [[A(1, 5)], [A(100, 9)], [A(101, 0)]]),
        ("LAST_VALUE", OverWindow("LAST_VALUE(ts) OVER (PARTITION BY v ORDER BY ts)"), Window),
        ("whole-partition SUM", OverWindow("SUM(ts) OVER (PARTITION BY v)"), Window),
        ("running SUM, descending", OverWindow("SUM(ts) OVER (PARTITION BY v ORDER BY ts DESC)"), Window),
        ("running SUM, ordered by another column", OverWindow("SUM(ts) OVER (ORDER BY v)"), Window),
        ("IN, the match goes", Where("ts IN (SELECT t FROM r)"), Goes),
        ("NOT IN, a match comes", Where("ts NOT IN (SELECT t FROM r)"), Comes),
        ("EXISTS, the match goes", Where("EXISTS (SELECT 1 FROM r WHERE r.t = a.ts)"), Goes),
        ("NOT EXISTS, a match comes", Where("NOT EXISTS (SELECT 1 FROM r WHERE r.t = a.ts)"), Comes),
        ("IN on another column", Where("v IN (SELECT w FROM r)"), Goes),
        ("EXCEPT", "SELECT ts, COUNT(*) AS c FROM (SELECT ts, v FROM a EXCEPT SELECT t, w FROM r) x GROUP BY ts", Comes),
        ("scalar subquery", OverScalar("(SELECT MAX(w) FROM r)"), [[A(1, 0), R(0, 5)], [A(100, 0)], [R(1, 9)]]),
        ("correlated scalar subquery", OverScalar("(SELECT MAX(w) FROM r WHERE r.t = a.ts)"), Comes),
        ("correlated COUNT", OverScalar("(SELECT COUNT(*) FROM r WHERE r.t = a.ts)"), Goes),
        ("correlated on another column", OverScalar("(SELECT MAX(t) FROM r WHERE r.w = a.v)"), Comes),
    ];

    // The parallel compile has no EXCEPT and no scalar subquery.
    private static bool RefusedInParallel(string sql) =>
        sql.Contains("EXCEPT", StringComparison.Ordinal) || sql.Contains("(SELECT MAX", StringComparison.Ordinal)
        || sql.Contains("(SELECT COUNT", StringComparison.Ordinal);

    public static TheoryData<int, bool, StepPath> Cases()
    {
        var data = new TheoryData<int, bool, StepPath>();
        for (var s = 0; s < Shapes.Length; s++)
        {
            foreach (var path in Enum.GetValues<StepPath>())
            {
                if (path is (StepPath.ParallelQuery or StepPath.ParallelProgram) && RefusedInParallel(Shapes[s].Sql))
                {
                    continue;
                }

                data.Add(s, true, path);
                if (Shapes[s].Sql.Contains("FROM r", StringComparison.Ordinal))
                {
                    data.Add(s, false, path);
                }
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void AChangeOfAnOldKey_ReachesTheGroupBy_OnEveryPath(int shape, bool otherLate, StepPath path)
    {
        var (name, sql, ticks) = Shapes[shape];
        var ddl = Ddl(2, otherLate);
        var expected = OuterJoinLatenessTests.Batch(ddl, sql, ticks.SelectMany(t => t).ToList());
        var actual = OuterJoinLatenessTests.Run(ddl, sql, ticks, path);
        Assert.True(expected.Equals(actual), $"{name} on {path}: expected {expected}, got {actual}");
    }

    private const long Second = 1_000_000;

    // A temporal filter over a LATENESS key e, with rows (e, w) in seconds; the clock moves alone.
    private static ZSet<StructuralRow, Z64> RunClock(
        string sql, IReadOnlyList<(long Clock, (long E, long W)[] Rows)> ticks, out ZSet<StructuralRow, Z64> batch, out CompiledQuery query)
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(
            "CREATE TABLE a (e TIMESTAMP NOT NULL LATENESS 2000000, w TIMESTAMP NOT NULL)"));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
        query = PlanToCircuit.Compile(plan);
        var sum = ZSet<StructuralRow, Z64>.Empty;
        var events = new List<InputEvent>();
        foreach (var (clock, rows) in ticks)
        {
            query.AdvanceClock(clock * Second);
            foreach (var (e, w) in rows)
            {
                object?[] row = [new Timestamp(e * Second), new Timestamp(w * Second)];
                events.Add(new InputEvent("a", row, 1));
                query.Table("a").Insert(row);
            }

            query.Step();
            sum += query.Current;
        }

        var tables = new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal)
        {
            ["a"] = IncrementalOracle.NetTable(events, "a"),
        };
        batch = BatchPlanEvaluator.Evaluate(
            plan, new BatchEvalContext(tables, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>(), now: ticks[^1].Clock * Second));
        return sum;
    }

    /// <summary>The clock alone moves rows of an old <c>LATENESS</c> key into or out of a temporal filter.</summary>
    [Theory]
    // Another column decides: the second row of key 45 appears at clock 50, long after e moved on.
    [InlineData("SELECT e, COUNT(*) AS c FROM a WHERE w <= NOW() GROUP BY e")]
    // Another column decides: the first row of key 45 goes at clock 30.
    [InlineData("SELECT e, COUNT(*) AS c FROM a WHERE w > NOW() - INTERVAL '20' SECOND GROUP BY e")]
    // The key itself, with no disappear bound: the rows at 45 and 47 share a group but appear in turn.
    [InlineData("SELECT DATE_TRUNC('MINUTE', e) AS g, COUNT(*) AS c FROM a WHERE e <= NOW() GROUP BY DATE_TRUNC('MINUTE', e)")]
    public void AClockDrivenChangeOfAnOldKey_ReachesTheGroupBy(string sql)
    {
        var actual = RunClock(
            sql,
            [(0, [(45, 10), (45, 50), (47, 47)]), (15, []), (16, [(5000, 5000)]), (31, []), (46, [(5100, 5100)]), (47, []), (60, [])],
            out var batch,
            out _);
        Assert.True(batch.Equals(actual), $"{sql}: expected {batch}, got {actual}");
    }

    /// <summary>The sources that bound the GROUP BY key <c>ts</c>, so the state it may collect: "" is none.</summary>
    [Theory]
    // LAG over an ascending key, and LEAD over a descending one, read only rows with a smaller key.
    [InlineData("LAG(ts) OVER (PARTITION BY v ORDER BY ts)", "a")]
    [InlineData("LEAD(ts) OVER (PARTITION BY v ORDER BY ts DESC)", "a")]
    [InlineData("LEAD(ts) OVER (PARTITION BY v ORDER BY ts)", "")]
    [InlineData("LAG(ts) OVER (PARTITION BY v ORDER BY ts DESC)", "")]
    [InlineData("LAG(ts) OVER (ORDER BY v, ts)", "")]
    [InlineData("FIRST_VALUE(ts) OVER (PARTITION BY v ORDER BY ts)", "")]
    // A partition key is the same in every row a change reaches.
    [InlineData("LEAD(v) OVER (PARTITION BY ts ORDER BY v)", "a")]
    [InlineData("SUM(v) OVER (PARTITION BY ts)", "a")]
    [InlineData("SUM(v) OVER (PARTITION BY v)", "")]
    [InlineData("SUM(v) OVER (PARTITION BY v ORDER BY ts)", "a")]
    [InlineData("SUM(v) OVER (PARTITION BY v ORDER BY ts RANGE BETWEEN 5 PRECEDING AND CURRENT ROW)", "a")]
    [InlineData("SUM(v) OVER (PARTITION BY v ORDER BY ts DESC)", "")]
    [InlineData("SUM(v) OVER (ORDER BY v)", "")]
    public void AWindow_BoundsTheKeyOnlyByWhatItsChangesReach(string call, string sources) =>
        AssertKeySources(OverWindow(call), otherLate: true, sources);

    [Theory]
    [InlineData("ts IN (SELECT t FROM r)", true, "a,r")]
    [InlineData("ts IN (SELECT t FROM r)", false, "")]
    [InlineData("ts NOT IN (SELECT t FROM r)", true, "a,r")]
    [InlineData("ts NOT IN (SELECT t FROM r)", false, "")]
    [InlineData("NOT EXISTS (SELECT 1 FROM r WHERE r.t = a.ts)", true, "a,r")]
    [InlineData("v IN (SELECT w FROM r)", true, "")]
    public void AMatch_BoundsTheKeyByBothSides(string predicate, bool otherLate, string sources) =>
        AssertKeySources(Where(predicate), otherLate, sources);

    [Theory]
    [InlineData("SELECT ts, COUNT(*) AS c FROM (SELECT ts, v FROM a EXCEPT SELECT t, w FROM r) x GROUP BY ts", true, "a,r")]
    [InlineData("SELECT ts, m, COUNT(*) AS c FROM (SELECT ts, (SELECT MAX(w) FROM r WHERE r.t = a.ts) AS m FROM a) x GROUP BY ts, m", true, "a,r")]
    [InlineData("SELECT ts, m, COUNT(*) AS c FROM (SELECT ts, (SELECT MAX(w) FROM r WHERE r.t = a.ts) AS m FROM a) x GROUP BY ts, m", false, "")]
    [InlineData("SELECT ts, m, COUNT(*) AS c FROM (SELECT ts, (SELECT MAX(w) FROM r) AS m FROM a) x GROUP BY ts, m", true, "")]
    public void AnExceptOrScalarSubquery_BoundsTheKeyByBothSidesOrNeither(string sql, bool otherLate, string sources) =>
        AssertKeySources(sql, otherLate, sources);

    private static void AssertKeySources(string sql, bool otherLate, string sources)
    {
        var info = MonotonicityAnalyzer.Analyze(OuterJoinLatenessTests.Plan(Ddl(2, otherLate), sql));
        var tables = info.RootColumns[0]?.Sources.Select(s => s.Table).Order(StringComparer.Ordinal) ?? Enumerable.Empty<string>();
        Assert.Equal(sources, string.Join(",", tables));
    }

    // Shapes whose GROUP BY keeps a frontier, among the ones that lose it.
    private static readonly string[] PbtShapes =
    [
        .. Shapes.Select(s => s.Sql),
        OverWindow("LAG(ts) OVER (PARTITION BY v ORDER BY ts)"),
        OverWindow("LAG(ts, 2) OVER (ORDER BY ts, v)"),
        OverWindow("LEAD(ts) OVER (PARTITION BY v ORDER BY ts DESC)"),
        OverWindow("LEAD(v) OVER (PARTITION BY ts ORDER BY v)"),
        OverWindow("SUM(v) OVER (PARTITION BY ts)"),
        OverWindow("SUM(v) OVER (ORDER BY ts)"),
        OverWindow("SUM(v) OVER (PARTITION BY v ORDER BY ts RANGE BETWEEN 5 PRECEDING AND CURRENT ROW)"),
        OverWindow("SUM(v) OVER (PARTITION BY v ORDER BY ts DESC RANGE BETWEEN 5 PRECEDING AND CURRENT ROW)"),
        "SELECT DISTINCT ts FROM a WHERE ts IN (SELECT t FROM r)",
        "SELECT x.ts, r.w FROM (SELECT ts FROM a WHERE ts NOT IN (SELECT t FROM r)) x JOIN r ON x.ts = r.t + 1",
        Where("ts IN (SELECT t FROM r GROUP BY t HAVING COUNT(*) > 1)"),
        Where("ts IN (SELECT t FROM r) AND ts NOT IN (SELECT t FROM r WHERE w > 1)"),
        "SELECT ts, COUNT(*) AS c FROM (SELECT ts, v FROM a EXCEPT SELECT t, w FROM r EXCEPT SELECT t + 1, w FROM r) x GROUP BY ts",
    ];

    // An event inserts a row, or (Delete) deletes one inserted before it.
    private static readonly Gen<(bool A, int Ts, int V, bool Delete)[][]> GenTicks =
        Gen.Select(Gen.Bool, Gen.Int[0, 30], Gen.Int[0, 2], Gen.Int[0, 3]).Select(t => (t.Item1, t.Item2, t.Item3, t.Item4 == 0))
            .Array[0, 5].Array[1, 8];

    private static InputEvent[][] Events((bool A, int Ts, int V, bool Delete)[][] ticks)
    {
        var live = new List<InputEvent>();
        return ticks.Select(tick => tick.Select(e =>
        {
            if (e.Delete && live.Count > 0)
            {
                var old = live[e.Ts % live.Count];
                live.Remove(old);
                return old with { Weight = -1 };
            }

            var added = e.A ? A(e.Ts, e.V) : R(e.Ts, e.V);
            live.Add(added);
            return added;
        })
        // An insert and its delete in one step cancel at the input and advance no frontier.
        .GroupBy(e => (e.Table, (long)e.Row[0]!, (int)e.Row[1]!))
        .Select(g => g.First() with { Weight = g.Sum(e => e.Weight) })
        .Where(e => e.Weight != 0)
        .ToArray()).ToArray();
    }

    /// <summary>Every shape on every path equals the batch answer over the rows that were not late,
    /// whichever side a change comes from, deletes too.</summary>
    [Fact]
    public void Incremental_EqualsBatchOverAdmitted_WithDeletes()
    {
        Gen.Select(Gen.Int[0, 12], Gen.OneOfConst(PbtShapes), GenTicks, Gen.OneOfConst(Enum.GetValues<StepPath>()))
            .Sample(
                (lateness, sql, raw, path) =>
                {
                    if (path is (StepPath.ParallelQuery or StepPath.ParallelProgram) && RefusedInParallel(sql))
                    {
                        path = StepPath.Query;
                    }

                    var ticks = Events(raw);
                    if (!sql.Contains("FROM r", StringComparison.Ordinal))
                    {
                        ticks = ticks.Select(t => t.Where(e => e.Table == "a").ToArray()).ToArray();
                    }

                    var ddl = Ddl(lateness);
                    var expected = OuterJoinLatenessTests.Batch(ddl, sql, LatenessPbtTests.SimulateAdmit(ticks, lateness));
                    var actual = OuterJoinLatenessTests.Run(ddl, sql, ticks, path);
                    Assert.True(expected.Equals(actual), $"{sql} on {path}, LATENESS {lateness}: expected {expected}, got {actual}");
                },
                iter: 4000);
    }
}
