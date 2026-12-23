// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Tests.EndToEnd;

namespace DbspNet.Tests.Sql;

/// <summary>
/// The preserved key of an outer join on a <c>LATENESS</c> column is bounded by both sides'
/// frontiers. A row of the other side still changes the preserved rows of its key: it matches a
/// NULL-padded row (or stops matching it), however far the preserved side's frontier has moved.
/// The analyzer bounded the key by the preserved side alone, so a GROUP BY, a DISTINCT, a window or
/// a join over the key collected state that such a row still needed, and lost the change. No row in
/// these tests is late, so the answer is the batch evaluation over every row.
/// </summary>
public class OuterJoinLatenessTests
{
    private static readonly string[] BothLate =
    [
        "CREATE TABLE a (ts BIGINT NOT NULL LATENESS 2, v INT NOT NULL)",
        "CREATE TABLE r (t BIGINT NOT NULL LATENESS 2, w INT NOT NULL)",
        "CREATE TABLE b (t BIGINT NOT NULL LATENESS 2, w INT NOT NULL)",
    ];

    // Only the preserved side declares LATENESS: r may change any key at any time.
    private static readonly string[] PreservedLate =
    [
        "CREATE TABLE a (ts BIGINT NOT NULL LATENESS 2, v INT NOT NULL)",
        "CREATE TABLE r (t BIGINT NOT NULL, w INT NOT NULL)",
        "CREATE TABLE b (t BIGINT NOT NULL, w INT NOT NULL)",
    ];

    /// <summary>Where a query runs. LATENESS forces the structural compile, and the typed parallel
    /// compile refuses it.</summary>
    public enum StepPath
    {
        Query,
        QuerySpine,
        ParallelQuery,
        Program,
        ProgramSpine,
        ParallelProgram,
    }

    private static InputEvent A(long ts, int v) => new("a", [ts, v], 1);

    private static InputEvent R(long t, int w, long weight = 1) => new("r", [t, w], weight);

    private static InputEvent B(long t, int w) => new("b", [t, w], 1);

    // a moves on to 100 (frontier 98); then r matches the old a row at 1, or stops matching it.
    private static readonly InputEvent[][] LeftMatches = [[A(1, 0), R(0, 10)], [A(100, 0)], [R(1, 20)]];
    private static readonly InputEvent[][] LeftUnmatches = [[A(1, 0), R(1, 10)], [A(100, 0)], [R(1, 10, -1)]];

    // The mirror image for a RIGHT JOIN: r moves on, then a matches the old r row.
    private static readonly InputEvent[][] RightMatches =
        [[new("r", [1L, 0], 1), new("a", [0L, 10], 1)], [new("r", [100L, 0], 1)], [new("a", [1L, 20], 1)]];

    private static readonly (string Name, string[] Ddl, string Sql, InputEvent[][] Ticks)[] Shapes =
    [
        ("left join, GROUP BY the preserved key, a match comes", BothLate,
            "SELECT a.ts, COUNT(*) AS c, SUM(r.w) AS s FROM a LEFT JOIN r ON a.ts = r.t GROUP BY a.ts", LeftMatches),
        ("left join, GROUP BY the preserved key, a match goes", BothLate,
            "SELECT a.ts, COUNT(*) AS c, SUM(r.w) AS s FROM a LEFT JOIN r ON a.ts = r.t GROUP BY a.ts", LeftUnmatches),
        ("left join, the other side without LATENESS", PreservedLate,
            "SELECT a.ts, COUNT(*) AS c, SUM(r.w) AS s FROM a LEFT JOIN r ON a.ts = r.t GROUP BY a.ts", LeftMatches),
        ("right join, GROUP BY the preserved key", BothLate,
            "SELECT r.t, COUNT(*) AS c, SUM(a.v) AS s FROM a RIGHT JOIN r ON a.ts = r.t GROUP BY r.t", RightMatches),
        ("right join, the other side without LATENESS", PreservedLate,
            "SELECT a.ts, COUNT(*) AS c, SUM(r.w) AS s FROM r RIGHT JOIN a ON r.t = a.ts GROUP BY a.ts", LeftMatches),
        ("left join, DISTINCT", BothLate,
            "SELECT DISTINCT a.ts, r.w FROM a LEFT JOIN r ON a.ts = r.t", LeftUnmatches),
        ("left join, then a join on the preserved key", BothLate,
            "SELECT x.ts, x.w, b.w AS bw FROM (SELECT a.ts, r.w FROM a LEFT JOIN r ON a.ts = r.t) x JOIN b ON x.ts = b.t",
            [[A(1, 0), R(0, 10), B(1, 5)], [A(100, 0), B(100, 0)], [R(1, 20)]]),
        ("left join, a window ordered by the preserved key", BothLate,
            "SELECT a.ts, r.w, SUM(a.v) OVER (ORDER BY a.ts RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) AS s " +
            "FROM a LEFT JOIN r ON a.ts = r.t",
            LeftMatches),
    ];

    public static TheoryData<int, StepPath> Cases()
    {
        var data = new TheoryData<int, StepPath>();
        for (var s = 0; s < Shapes.Length; s++)
        {
            foreach (var path in Enum.GetValues<StepPath>())
            {
                data.Add(s, path);
            }
        }

        return data;
    }

    /// <summary>A row of the other side that matches an old preserved row, or stops matching it,
    /// after the preserved side's frontier has passed it, still reaches the result.</summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public void AnOtherSideRow_ChangesAnOldPreservedKey_OnEveryPath(int shape, StepPath path)
    {
        var (name, ddl, sql, ticks) = Shapes[shape];
        var expected = Batch(ddl, sql, ticks);
        var actual = Run(ddl, sql, ticks, path);
        Assert.True(expected.Equals(actual), $"{name} on {path}: expected {expected}, got {actual}");
    }

    internal static LogicalPlan Plan(string[] ddl, string sql)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var s in ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
    }

    private static ZSet<StructuralRow, Z64> Batch(string[] ddl, string sql, InputEvent[][] ticks) =>
        Batch(ddl, sql, ticks.SelectMany(t => t).ToList());

    /// <summary>The batch answer over <paramref name="events"/>, which leaves the late rows out.</summary>
    internal static ZSet<StructuralRow, Z64> Batch(string[] ddl, string sql, IReadOnlyList<InputEvent> events)
    {
        var tables = new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal)
        {
            ["a"] = IncrementalOracle.NetTable(events, "a"),
            ["r"] = IncrementalOracle.NetTable(events, "r"),
            ["b"] = IncrementalOracle.NetTable(events, "b"),
        };
        return BatchPlanEvaluator.Evaluate(
            Plan(ddl, sql), new BatchEvalContext(tables, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>()));
    }

    internal static ZSet<StructuralRow, Z64> Run(string[] ddl, string sql, InputEvent[][] ticks, StepPath path)
    {
        var spine = new CompileOptions { TraceFamily = TraceFamily.Spine };
        var outputs = new HashSet<string>(StringComparer.Ordinal) { "v" };
        string[] program = [.. ddl, "CREATE VIEW v AS " + sql];
        var sum = ZSet<StructuralRow, Z64>.Empty;
        switch (path)
        {
            case StepPath.Query or StepPath.QuerySpine:
                {
                    var q = PlanToCircuit.Compile(Plan(ddl, sql), snapshotCodecs: null, path == StepPath.QuerySpine ? spine : null);
                    foreach (var tick in ticks)
                    {
                        Push(tick, (t, row, w) => q.Table(t).Push([(row, w)]), q.Inputs.ContainsKey);
                        q.Step();
                        sum += q.Current;
                    }

                    return sum;
                }

            case StepPath.ParallelQuery:
                {
                    Assert.True(PlanToCircuit.TryCompileParallel(Plan(ddl, sql), 2, out var compiled));
                    using var q = compiled!;
                    foreach (var tick in ticks)
                    {
                        Push(tick, (t, row, w) => q.Table(t).Push([(row, w)]), q.Inputs.ContainsKey);
                        q.Step();
                        sum += q.Current;
                    }

                    return sum;
                }

            case StepPath.Program or StepPath.ProgramSpine:
                {
                    var p = SqlProgram.Compile(program, outputs, options: path == StepPath.ProgramSpine ? spine : null);
                    foreach (var tick in ticks)
                    {
                        Push(tick, (t, row, w) => p.Table(t).Push([(row, w)]), _ => true);
                        p.Step();
                    }

                    return p.Outputs["v"].CurrentView;
                }

            default:
                {
                    Assert.True(SqlProgram.TryCompileParallel(program, outputs, 2, out var compiled));
                    using var p = compiled!;
                    foreach (var tick in ticks)
                    {
                        Push(tick, (t, row, w) => p.Table(t).Push([(row, w)]), _ => true);
                        p.Step();
                    }

                    return p.Outputs["v"].CurrentView;
                }
        }
    }

    private static void Push(InputEvent[] tick, Action<string, object?[], long> push, Func<string, bool> reads)
    {
        foreach (var e in tick.Where(e => reads(e.Table)))
        {
            push(e.Table, e.Row, e.Weight);
        }
    }
}
