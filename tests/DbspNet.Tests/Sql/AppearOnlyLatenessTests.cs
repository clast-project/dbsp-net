// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using CsCheck;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.EndToEnd;
using StepPath = DbspNet.Tests.Sql.OuterJoinLatenessTests.StepPath;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A temporal filter with only an appear bound (<c>ts &lt;= NOW() - a</c>) over a <c>LATENESS</c>
/// column (#140). After a step at clock <c>C</c>, a later step changes its output only by the clock
/// bringing in a row not yet valid (key above <c>C − a</c>) or by an input change (key not below the
/// <c>LATENESS</c> frontier <c>F</c>), so an operator above it collects by <c>min(F, C − a)</c>.
/// </summary>
public class AppearOnlyLatenessTests
{
    private const long Sec = 1_000_000L;
    private const long Day = 86_400L * Sec;

    private static string[] Ddl(long latenessMicros) =>
    [
        $"CREATE TABLE a (ts TIMESTAMP NOT NULL LATENESS {latenessMicros}, v INT NOT NULL)",
        $"CREATE TABLE r (t TIMESTAMP NOT NULL LATENESS {latenessMicros}, w INT NOT NULL)",
    ];

    // ---- The analyzer's verdicts ----

    /// <summary>The sources that bound the root's first column: "" is none, "now" the clock.</summary>
    [Theory]
    // The appear-only filter: the input's frontier and the clock's, together.
    [InlineData("SELECT ts, COUNT(*) AS c FROM a WHERE ts <= NOW() GROUP BY ts", true, "a,now")]
    [InlineData("SELECT ts, COUNT(*) AS c FROM a WHERE ts < NOW() - INTERVAL '3' SECOND GROUP BY ts", true, "a,now")]
    [InlineData("SELECT DATE_TRUNC('MINUTE', ts) AS g, COUNT(*) AS c FROM a WHERE ts <= NOW() GROUP BY DATE_TRUNC('MINUTE', ts)", true, "a,now")]
    [InlineData("SELECT CAST(ts AS DATE) AS d, COUNT(*) AS c FROM a WHERE CAST(ts AS DATE) <= CURRENT_DATE - INTERVAL '1' DAY GROUP BY CAST(ts AS DATE)", true, "a,now")]
    // Without LATENESS on the key, the clock alone bounds nothing: an input change reaches any key.
    [InlineData("SELECT ts, COUNT(*) AS c FROM a WHERE ts <= NOW() GROUP BY ts", false, "")]
    // The input's mark has a transform the clock's frontier does not share.
    [InlineData("SELECT m, COUNT(*) AS c FROM (SELECT DATE_TRUNC('MINUTE', ts) AS m FROM a) x WHERE m <= NOW() GROUP BY m", true, "")]
    // ts + 1 s is bounded by ts's own frontier, no transform: it combines with the clock.
    [InlineData("SELECT t2, COUNT(*) AS c FROM (SELECT ts + INTERVAL '1' SECOND AS t2 FROM a) x WHERE t2 <= NOW() GROUP BY t2", true, "a,now")]
    // A disappear bound needs no input mark: the clock bounds the key alone.
    [InlineData("SELECT ts, COUNT(*) AS c FROM a WHERE ts > NOW() - INTERVAL '5' SECOND GROUP BY ts", false, "now")]
    public void TheKeyIsBoundedByTheInputAndTheClock(string sql, bool late, string sources)
    {
        string[] ddl = late
            ? Ddl(2 * Sec)
            : ["CREATE TABLE a (ts TIMESTAMP NOT NULL, v INT NOT NULL)"];
        var info = MonotonicityAnalyzer.Analyze(OuterJoinLatenessTests.Plan(ddl, sql));
        var names = info.RootColumns[0]?.Sources
            .Select(s => s.Table.StartsWith('\u0001') ? "now" : s.Table)
            .Order(StringComparer.Ordinal) ?? Enumerable.Empty<string>();
        Assert.Equal(sources, string.Join(",", names));
    }

    /// <summary>Another column of the filter's input stays unmarked: the clock changes rows with any
    /// value there.</summary>
    [Fact]
    public void AnotherColumnStaysUnmarked()
    {
        var info = MonotonicityAnalyzer.Analyze(OuterJoinLatenessTests.Plan(
            ["CREATE TABLE a (ts TIMESTAMP NOT NULL LATENESS 2000000, e TIMESTAMP NOT NULL LATENESS 2000000)"],
            "SELECT e, COUNT(*) AS c FROM a WHERE ts <= NOW() GROUP BY e"));
        Assert.Null(info.RootColumns[0]);
    }

    // ---- The state is collected ----

    /// <summary>One row a second, the clock on the newest: the GROUP BY keeps only the groups at or
    /// above <c>min(F, C − 10 s) = 190 s</c>.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TheGroupByCollects_OnTheQueryPath(bool spine)
    {
        var q = PlanToCircuit.Compile(
            OuterJoinLatenessTests.Plan(Ddl(2 * Sec), "SELECT ts, COUNT(*) AS c FROM a WHERE ts <= NOW() - INTERVAL '10' SECOND GROUP BY ts"),
            snapshotCodecs: null,
            spine ? new CompileOptions { TraceFamily = TraceFamily.Spine } : null);
        var sum = ZSet<StructuralRow, Z64>.Empty;
        for (long t = 0; t <= 200; t++)
        {
            q.AdvanceClock(t * Sec);
            q.Table("a").Insert(new Timestamp(t * Sec), 1);
            q.Step();
            sum += q.Current;
        }

        Assert.Equal(191, sum.Count);
        var agg = Assert.Single(GcSites(q.Circuit.CollectStats()));
        Assert.Equal(190 * Sec, agg.GcFrontier);
        Assert.InRange(agg.RetainedRows, 1, 2);
    }

    /// <summary>The same through a view the GROUP BY reads, inlined or its own stream. (A parallel
    /// circuit reports no frontier; the property test covers it.)</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TheGroupByCollects_OnTheProgramPath(bool recentIsOutput)
    {
        string[] sql =
        [
            Ddl(2 * Sec)[0],
            "CREATE VIEW recent AS SELECT ts, v FROM a WHERE ts <= NOW() - INTERVAL '10' SECOND",
            "CREATE VIEW out AS SELECT ts, COUNT(*) AS c FROM recent GROUP BY ts",
        ];
        var p = SqlProgram.Compile(sql, new HashSet<string>(recentIsOutput ? ["recent", "out"] : ["out"], StringComparer.Ordinal));
        for (long t = 0; t <= 200; t++)
        {
            p.AdvanceClock(t * Sec);
            p.Table("a").Insert(new Timestamp(t * Sec), 1);
            p.Step();
        }

        Assert.Equal(191, p.Outputs["out"].RowCount);
        var agg = Assert.Single(GcSites(p.Circuit.CollectStats()));
        Assert.Equal(190 * Sec, agg.GcFrontier);
        Assert.InRange(agg.RetainedRows, 1, 2);
    }

    /// <summary><c>CAST(ts AS DATE)</c> under <c>CURRENT_DATE</c>: the frontier is the day the clock
    /// gives, in the key's own day numbers, or the LATENESS frontier's day if that is lower.</summary>
    [Fact]
    public void ADateKeyCollects()
    {
        var q = PlanToCircuit.Compile(OuterJoinLatenessTests.Plan(
            Ddl(Day),
            "SELECT CAST(ts AS DATE) AS d, COUNT(*) AS c FROM a "
            + "WHERE CAST(ts AS DATE) <= CURRENT_DATE - INTERVAL '1' DAY GROUP BY CAST(ts AS DATE)"));
        const long Step = 6 * 3600 * Sec;
        for (long i = 0; i <= 200; i++)
        {
            q.AdvanceClock(i * Step);
            q.Table("a").Insert(new Timestamp(i * Step), 1);
            q.Step();
        }

        // Clock at day 50: the clock bounds the key at day 49; LATENESS at 50 d − 1 d = day 49.
        var agg = Assert.Single(GcSites(q.Circuit.CollectStats()));
        Assert.Equal(49, agg.GcFrontier);
        Assert.InRange(agg.RetainedRows, 1, 2);
    }

    // Stateful operators with a GC frontier wired, other than the temporal filter itself (which
    // reports the clock) and the LATENESS operators at the inputs.
    private static List<OperatorStat> GcSites(IEnumerable<OperatorStat> stats) =>
        stats.Where(s => s.GcFrontier is not null && s.Name != "TemporalFilter" && !s.Name.Contains("Lateness", StringComparison.Ordinal))
            .ToList();

    // ---- Incremental equals batch with a moving clock ----

    private static readonly string[] PbtShapes =
    [
        "SELECT ts, COUNT(*) AS c FROM a WHERE ts <= NOW() GROUP BY ts",
        "SELECT ts, COUNT(*) AS c FROM a WHERE ts < NOW() GROUP BY ts",
        "SELECT ts, v, SUM(v) AS s FROM a WHERE ts <= NOW() - INTERVAL '3' SECOND GROUP BY ts, v",
        "SELECT ts, COUNT(*) AS c FROM a WHERE ts < NOW() + INTERVAL '2' SECOND GROUP BY ts",
        "SELECT DATE_TRUNC('MINUTE', ts) AS g, COUNT(*) AS c FROM a WHERE ts <= NOW() GROUP BY DATE_TRUNC('MINUTE', ts)",
        "SELECT DISTINCT ts FROM a WHERE ts <= NOW() - INTERVAL '1' SECOND",
        "SELECT v, COUNT(*) AS c FROM a WHERE ts <= NOW() GROUP BY v",
        "SELECT x.ts, r.w FROM (SELECT ts FROM a WHERE ts <= NOW()) x JOIN r ON x.ts = r.t",
        "SELECT ts, COUNT(*) AS c FROM (SELECT ts FROM a WHERE ts <= NOW() "
        + "UNION ALL SELECT ts FROM a WHERE ts > NOW() - INTERVAL '5' SECOND) u GROUP BY ts",
        "SELECT ts, COUNT(*) AS c FROM (SELECT ts FROM a WHERE ts <= NOW() "
        + "UNION ALL SELECT t FROM r WHERE t <= NOW() - INTERVAL '2' SECOND) u GROUP BY ts",
    ];

    // The shapes the parallel compile refuses run on the serial query path instead.
    private static readonly Gen<(bool A, int Ts, int V, bool Delete)[][]> GenTicks =
        Gen.Select(Gen.Bool, Gen.Int[0, 30], Gen.Int[0, 2], Gen.Int[0, 3]).Select(t => (t.Item1, t.Item2, t.Item3, t.Item4 == 0))
            .Array[0, 5].Array[1, 8];

    // The clock: a start, then a step of 0–6 s before each tick.
    private static readonly Gen<(int Start, int[] Steps)> GenClock = Gen.Select(Gen.Int[-5, 20], Gen.Int[0, 6].Array[8]);

    /// <summary>Every shape on every path, with the clock moving between steps, equals the batch
    /// answer at the last clock over the rows that were not late, deletes too.</summary>
    [Fact]
    public void Incremental_EqualsBatchOverAdmitted_WithAMovingClock()
    {
        Gen.Select(Gen.Int[0, 12], Gen.OneOfConst(PbtShapes), GenTicks, GenClock, Gen.OneOfConst(Enum.GetValues<StepPath>()))
            .Sample(
                (lateness, sql, raw, clock, path) =>
                {
                    var ticks = Events(raw);
                    if (!sql.Contains("FROM r", StringComparison.Ordinal) && !sql.Contains("JOIN r", StringComparison.Ordinal))
                    {
                        ticks = ticks.Select(t => t.Where(e => e.Table == "a").ToArray()).ToArray();
                    }

                    var clocks = new long[ticks.Length];
                    long c = clock.Start;
                    for (var i = 0; i < ticks.Length; i++)
                    {
                        c += clock.Steps[i];
                        clocks[i] = c * Sec;
                    }

                    var ddl = Ddl(lateness * Sec);
                    var admitted = LatenessPbtTests.SimulateAdmit(ticks, lateness).Select(ToTimestamp).ToList();
                    var expected = Batch(ddl, sql, admitted, clocks[^1]);
                    var actual = Run(ddl, sql, ticks.Select(t => t.Select(ToTimestamp).ToArray()).ToArray(), clocks, path);
                    Assert.True(
                        expected.Equals(actual),
                        $"{sql} on {path}, LATENESS {lateness} s, clocks [{string.Join(", ", clocks.Select(x => x / Sec))}]: expected {expected}, got {actual}");
                },
                iter: 3000);
    }

    // Seconds (a boxed long, as SimulateAdmit reads them) to a TIMESTAMP.
    private static InputEvent ToTimestamp(InputEvent e) =>
        e with { Row = [new Timestamp((long)e.Row[0]! * Sec), e.Row[1]] };

    // An event inserts a row, or (Delete) deletes one inserted before it; ts in seconds.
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

            var added = new InputEvent(e.A ? "a" : "r", [(long)e.Ts, e.V], 1);
            live.Add(added);
            return added;
        })
        // An insert and its delete in one step cancel at the input and advance no frontier.
        .GroupBy(e => (e.Table, (long)e.Row[0]!, (int)e.Row[1]!))
        .Select(g => g.First() with { Weight = g.Sum(e => e.Weight) })
        .Where(e => e.Weight != 0)
        .ToArray()).ToArray();
    }

    private static ZSet<StructuralRow, Z64> Batch(string[] ddl, string sql, IReadOnlyList<InputEvent> events, long now)
    {
        var tables = new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal)
        {
            ["a"] = IncrementalOracle.NetTable(events, "a"),
            ["r"] = IncrementalOracle.NetTable(events, "r"),
        };
        return BatchPlanEvaluator.Evaluate(
            OuterJoinLatenessTests.Plan(ddl, sql),
            new BatchEvalContext(tables, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>(), now: now));
    }

    private static ZSet<StructuralRow, Z64> Run(string[] ddl, string sql, InputEvent[][] ticks, long[] clocks, StepPath path)
    {
        var spine = new CompileOptions { TraceFamily = TraceFamily.Spine };
        var outputs = new HashSet<string>(StringComparer.Ordinal) { "v" };
        string[] program = [.. ddl, "CREATE VIEW v AS " + sql];
        var sum = ZSet<StructuralRow, Z64>.Empty;
        switch (path)
        {
            case StepPath.Query or StepPath.QuerySpine:
                {
                    var q = PlanToCircuit.Compile(OuterJoinLatenessTests.Plan(ddl, sql), snapshotCodecs: null, path == StepPath.QuerySpine ? spine : null);
                    for (var i = 0; i < ticks.Length; i++)
                    {
                        q.AdvanceClock(clocks[i]);
                        Push(ticks[i], (t, row, w) => q.Table(t).Push([(row, w)]), q.Inputs.ContainsKey);
                        q.Step();
                        sum += q.Current;
                    }

                    return sum;
                }

            case StepPath.ParallelQuery:
                {
                    Assert.True(PlanToCircuit.TryCompileParallel(OuterJoinLatenessTests.Plan(ddl, sql), 2, out var compiled));
                    using var q = compiled!;
                    for (var i = 0; i < ticks.Length; i++)
                    {
                        q.AdvanceClock(clocks[i]);
                        Push(ticks[i], (t, row, w) => q.Table(t).Push([(row, w)]), q.Inputs.ContainsKey);
                        q.Step();
                        sum += q.Current;
                    }

                    return sum;
                }

            case StepPath.Program or StepPath.ProgramSpine:
                {
                    var p = SqlProgram.Compile(program, outputs, options: path == StepPath.ProgramSpine ? spine : null);
                    for (var i = 0; i < ticks.Length; i++)
                    {
                        p.AdvanceClock(clocks[i]);
                        Push(ticks[i], (t, row, w) => p.Table(t).Push([(row, w)]), _ => true);
                        p.Step();
                    }

                    return p.Outputs["v"].CurrentView;
                }

            default:
                {
                    Assert.True(SqlProgram.TryCompileParallel(program, outputs, 2, out var compiled));
                    using var p = compiled!;
                    for (var i = 0; i < ticks.Length; i++)
                    {
                        p.AdvanceClock(clocks[i]);
                        Push(ticks[i], (t, row, w) => p.Table(t).Push([(row, w)]), _ => true);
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
