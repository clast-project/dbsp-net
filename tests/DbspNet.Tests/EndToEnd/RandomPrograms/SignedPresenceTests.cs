// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// #25 (decided 2026-12-10): under DBSPNET_SIGNED_INPUTS the exact MIN, MAX, COUNT(DISTINCT),
/// APPROX_COUNT_DISTINCT and NULLable SUM decide presence per VALUE (its summed weight), so a query
/// gives the same answer with or without a projection below the aggregate. Each case runs a signed
/// program with the plain view and the projected view through the batch oracle and every engine
/// (serial and parallel program, single query structural and typed, serial and parallel), then
/// through the program's other state forms (spine, blocks off, small blocks with window chunks,
/// typed program views).
/// </summary>
public sealed class SignedPresenceTests
{
    // a (k INT, x INT, y BIGINT, z INT). Rows that differ only in z cancel once z is projected away.
    private static readonly IReadOnlyList<Push>[] Ticks =
    [
        // Group 2: y=10 and y=30 each held by a row at +1 and a never-inserted row at -1; y=20 present.
        // Group 3: y=4 likewise; the only other row has a NULL y.
        // Group 4: y=5 only at -1, a value whose summed weight is negative: absent (Feldera's MIN and
        // MAX would take it, as non-zero; its COUNT(DISTINCT), and ours, need it positive).
        [
            new("a",
            [
                ([2, 5, 10L, 0], 1), ([2, 5, 10L, 1], -1), ([2, 6, 20L, 0], 1), ([2, 7, 30L, 0], 1), ([2, 7, 30L, 1], -1),
                ([3, 1, 4L, 0], 1), ([3, 1, 4L, 1], -1), ([3, 2, null, 0], 1),
                ([4, 1, 5L, 0], -1), ([4, 2, 6L, 0], 1), ([4, 3, null, 0], 1),
            ]),
        ],

        // The missing inserts arrive: every value is present, and the tables are well-formed.
        [new("a", [([2, 5, 10L, 1], 1), ([2, 7, 30L, 1], 1), ([3, 1, 4L, 1], 1)])],

        // A real delete of the y=10 row, and a never-inserted y=20 row retracted: y=20 nets 0 though
        // the row holding it is still at +1, so per value only y=30 is left in group 2.
        [new("a", [([2, 5, 10L, 0], -1), ([2, 9, 20L, 5], -1)])],
    ];

    public static TheoryData<string, string[]> GroupedCases => new()
    {
        // Per row, the plain view gave 3 / 10 / 30 / 3 in group 2 and 1 / 4 / 4 / 0 / 1 in group 3 at
        // tick 1, 2 / 20 / 30 / 2 in group 2 at tick 3, and SUM 1 in group 4; the projected view gave
        // the answers below.
        { "COUNT(DISTINCT y)", ["(n2, n1)x1 (n3, n0)x1 (n4, n1)x1", "(n2, n3)x1 (n3, n1)x1 (n4, n1)x1", "(n2, n1)x1 (n3, n1)x1 (n4, n1)x1"] },
        { "MIN(y)", ["(n2, n20)x1 (n3, ∅)x1 (n4, n6)x1", "(n2, n10)x1 (n3, n4)x1 (n4, n6)x1", "(n2, n30)x1 (n3, n4)x1 (n4, n6)x1"] },
        { "MAX(y)", ["(n2, n20)x1 (n3, ∅)x1 (n4, n6)x1", "(n2, n30)x1 (n3, n4)x1 (n4, n6)x1", "(n2, n30)x1 (n3, n4)x1 (n4, n6)x1"] },
        { "SUM(y)", ["(n2, n20)x1 (n3, ∅)x1 (n4, ∅)x1", "(n2, n60)x1 (n3, n4)x1 (n4, ∅)x1", "(n2, n30)x1 (n3, n4)x1 (n4, ∅)x1"] },
        { "APPROX_COUNT_DISTINCT(y)", ["(n2, n1)x1 (n3, n0)x1 (n4, n1)x1", "(n2, n3)x1 (n3, n1)x1 (n4, n1)x1", "(n2, n1)x1 (n3, n1)x1 (n4, n1)x1"] },
    };

    /// <summary>The #25 example and MIN, MAX, NULLable SUM, APPROX_COUNT_DISTINCT: the plain and the
    /// projected view agree, with the per-value answer, after every tick and on every engine.</summary>
    [Theory]
    [MemberData(nameof(GroupedCases))]
    public void GroupedAggregate_SameWithAndWithoutAProjection_OnEveryEngine(string aggregate, string[] expected)
    {
        var program = Program(
            $"SELECT k, {aggregate} AS r FROM a GROUP BY k",
            $"SELECT k, {aggregate} AS r FROM (SELECT k, y FROM a) AS p GROUP BY k");
        AssertOracle(program, expected);
        AssertEngines(program);
        AssertStateForms(program);
    }

    /// <summary>
    /// The same cases with the optimizer's narrowing off, so each aggregate sees the input's other
    /// columns. With it on, both views narrow to (k, y) under the setting, which consolidates the
    /// cancelling rows before the aggregate runs and would hide a per-row form.
    /// </summary>
    [Theory]
    [MemberData(nameof(GroupedCases))]
    public void GroupedAggregate_SameWithoutNarrowing(string aggregate, string[] expected)
    {
        var program = Program(
            $"SELECT k, {aggregate} AS r FROM a GROUP BY k",
            $"SELECT k, {aggregate} AS r FROM (SELECT k, y FROM a) AS p GROUP BY k");
        var saved = NonLinearNarrowingMode.Mode;
        NonLinearNarrowingMode.Mode = NonLinearNarrowing.Never;
        try
        {
            AssertOracle(program, expected);
            AssertEngines(program);
            AssertStateForms(program);
        }
        finally
        {
            NonLinearNarrowingMode.Mode = saved;
        }
    }

    /// <summary>
    /// A SUM whose argument is NOT NULL (here a COALESCE) takes only a NULLable argument's rule in
    /// name (PR #35 review): its non-NULL rows' summed weight is the group's total, and a group whose
    /// weights cancel has no row at all. The global form's zero total takes the empty values (NULL),
    /// as with no rows.
    /// </summary>
    [Theory]
    [InlineData("SELECT k, SUM(COALESCE(y, 0)) AS r FROM a GROUP BY k",
        "SELECT k, SUM(COALESCE(y, 0)) AS r FROM (SELECT k, y FROM a) AS p GROUP BY k",
        "", "(n5, n7)x1")]
    [InlineData("SELECT SUM(COALESCE(y, 0)) AS r FROM a",
        "SELECT SUM(COALESCE(y, 0)) AS r FROM (SELECT y FROM a) AS p",
        "(∅)x1", "(n7)x1")]
    public void NotNullSum_OfCancellingWeights_HasNoGroup(string plain, string projected, string first, string second)
    {
        var program = new RandomProgram(TypeFamily.ByName("int"), 0, Signed: true,
            [new ProgramView("plain", plain, plain), new ProgramView("projected", projected, projected)],
            [
                [new("a", [([5, 1, 7L, 0], 1), ([5, 1, 8L, 1], -1)])],
                [new("a", [([5, 1, 8L, 1], 1)])],
            ]);
        AssertOracle(program, [first, second]);
        AssertEngines(program);
        AssertStateForms(program);
    }

    /// <summary>Several presence aggregates in one GROUP BY (the trace-backed typed composite, not the
    /// linear one), and a global aggregate.</summary>
    [Theory]
    [InlineData("SELECT k, MIN(y) AS mn, MAX(y) AS mx, COUNT(DISTINCT y) AS cd, SUM(y) AS s FROM a GROUP BY k",
        "SELECT k, MIN(y) AS mn, MAX(y) AS mx, COUNT(DISTINCT y) AS cd, SUM(y) AS s FROM (SELECT k, y FROM a) AS p GROUP BY k",
        "(n2, n20, n20, n1, n20)x1 (n3, ∅, ∅, n0, ∅)x1 (n4, n6, n6, n1, ∅)x1",
        "(n2, n30, n30, n1, n30)x1 (n3, n4, n4, n1, n4)x1 (n4, n6, n6, n1, ∅)x1")]
    [InlineData("SELECT COUNT(DISTINCT y) AS cd, MIN(y) AS mn FROM a",
        "SELECT COUNT(DISTINCT y) AS cd, MIN(y) AS mn FROM (SELECT y FROM a) AS p",
        "(n2, n6)x1",
        "(n3, n4)x1")]
    public void SeveralAggregates_AndAGlobalOne_SameWithAndWithoutAProjection(string plain, string projected, string first, string last)
    {
        var program = Program(plain, projected);
        AssertOracle(program, [first, null, last]);
        AssertEngines(program);
        AssertStateForms(program);
    }

    /// <summary>Window aggregates over RANGE frames: the frame's MIN, MAX and NULLable SUM take its
    /// values per value too. Both views output (k, x, …), so the cancelling rows cancel in the output.</summary>
    [Fact]
    public void WindowAggregate_SameWithAndWithoutAProjection()
    {
        const string select = "SELECT k, x, MIN(y) OVER w AS mn, MAX(y) OVER w AS mx, SUM(y) OVER w AS s FROM ";
        const string window = " WINDOW w AS (PARTITION BY k ORDER BY x)";
        var program = Program(select + "a" + window, select + "(SELECT k, x, y FROM a) AS p" + window);
        // Group 4's frame at x=1 holds only y=5 at -1 (no value present; the SUM's non-NULL weight
        // is -1, not 0), and at x=2 its weights sum to zero, so every aggregate takes its empty value.
        AssertOracle(program,
        [
            "(n2, n6, n20, n20, n20)x1 (n3, n2, ∅, ∅, ∅)x1 (n4, n1, ∅, ∅, n-5)x-1 (n4, n2, ∅, ∅, ∅)x1 (n4, n3, n6, n6, ∅)x1",
            null,
            null,
        ]);
        AssertEngines(program);
        AssertStateForms(program);
    }

    /// <summary>
    /// Why the typed linear aggregate stays off under SIGNED_INPUTS though its COUNT(DISTINCT) and SUM
    /// rules are the setting's: a DOUBLE accumulator drops its group when the non-NULL count reaches
    /// zero, which is sound only with no negative weight. Here the count passes through zero at tick 1
    /// with the sum at -1021, and the dropped state lost the -1 row's 1024. Found by the first sweep of
    /// this change, when it had switched the linear aggregates on (double, signed, seed 91001558).
    /// </summary>
    [Theory]
    [InlineData("SELECT k, SUM(y) AS s, AVG(y) AS av, COUNT(y) AS cy FROM a GROUP BY k")]
    [InlineData("SELECT k, AVG(y) AS av FROM a GROUP BY k")]
    public void DoubleSumThroughAZeroCount_KeepsTheRowsLeft(string sql)
    {
        var program = new RandomProgram(TypeFamily.ByName("double"), 91001558, Signed: true, [new ProgramView("v1", sql, sql)],
        [
            [new Push("a", [([1, 0.0, 1024.0, -1], -1)])],
            [new Push("a", [([1, null, 0.5, 1], 1), ([1, null, 0.5, 1], -1), ([1, null, 3.0, 1], 1)])],
            [new Push("a", [([1, null, 3.0, 1], -1)])],
        ]);
        AssertEngines(program);
    }

    /// <summary>The optimizer narrows below a presence aggregate under SIGNED_INPUTS (#25 lifted the
    /// guard PR #22 added), and the default build's plans are unchanged: MIN, MAX and COUNT(DISTINCT)
    /// over an input that may be signed keep their whole rows, and a NULLable SUM narrows.</summary>
    [Theory]
    [InlineData("MIN(y)", 4, 2)]
    [InlineData("MAX(y)", 4, 2)]
    [InlineData("COUNT(DISTINCT y)", 4, 2)]
    [InlineData("APPROX_COUNT_DISTINCT(y)", 4, 2)]
    [InlineData("SUM(y)", 2, 2)]
    public void Narrowing_IsTakenUnderSignedInputs_AndTheDefaultBuildIsUnchanged(string aggregate, int defaultArity, int signedArity)
    {
        var sql = $"SELECT k, {aggregate} AS r FROM a GROUP BY k";
        int Arity() => FindAggregate(PlanOptimizer.Optimize(SingleQueryEngine.Resolve(TypeFamily.ByName("int").Ddl, sql))).Input.Schema.Count;
        Assert.Equal(defaultArity, Arity());
        Assert.Equal(signedArity, Signed(Arity));

        // Join pruning below the aggregate too: only a.k, a.x, a.y and b.x survive (PR #22 kept all
        // seven columns of a MIN, MAX, COUNT(DISTINCT) or NULLable SUM's join under the setting).
        var join = $"SELECT a.k, {aggregate.Replace("y", "a.y", StringComparison.Ordinal)} AS r FROM a JOIN b ON a.x = b.x GROUP BY a.k";
        int JoinArity() => FindJoin(PlanOptimizer.Optimize(SingleQueryEngine.Resolve(TypeFamily.ByName("int").Ddl, join))).Schema.Count;
        Assert.Equal(4, Signed(JoinArity));
    }

    private static RandomProgram Program(string plain, string projected) =>
        new(TypeFamily.ByName("int"), 0, Signed: true,
            [new ProgramView("plain", plain, plain), new ProgramView("projected", projected, projected)], Ticks);

    /// <summary>The batch oracle (the plans as written): both views equal after every tick, and equal
    /// <paramref name="expected"/>'s entry for the tick where one is given.</summary>
    private static void AssertOracle(RandomProgram program, string?[] expected)
    {
        Signed(() =>
        {
            var oracle = new BatchOracle(program);
            for (var t = 0; t < program.Ticks.Count; t++)
            {
                foreach (var push in program.Ticks[t])
                {
                    oracle.Push(push.Table, push.Changes);
                }

                var plain = Show(oracle.View("plain"));
                Assert.Equal(plain, Show(oracle.View("projected")));
                if (t < expected.Length && expected[t] is { } want)
                {
                    Assert.Equal(want, plain);
                }
            }

            return 0;
        });
    }

    /// <summary>Every engine against the batch oracle (parallel ones against their serial
    /// counterparts), the optimizer's narrowing included; the typed compiles take part.</summary>
    private static void AssertEngines(RandomProgram program)
    {
        var outcome = ProgramOracle.Run(program, workers: 3);
        Assert.Null(outcome.Divergence);
        Assert.Null(outcome.AgreedError);
        Assert.DoesNotContain("typed", outcome.Refused);
    }

    /// <summary>The serial program over its other state forms, against the batch oracle.</summary>
    private static void AssertStateForms(RandomProgram program)
    {
        Run(program, new CompileOptions { TraceFamily = TraceFamily.Spine });
        Run(program, new CompileOptions { TypeEligibleProgramViews = true });
        using (TraceBlocksMode.Use(join: false))
        {
            Run(program, CompileOptions.Default);
        }

        using (TraceBlocksMode.Use(join: true, freezeEntries: 1, blockEntries: 2))
        using (TraceBlocksMode.UseChunks(promoteRows: 2, chunkRows: 2))
        {
            Run(program, CompileOptions.Default);
        }
    }

    private static void Run(RandomProgram program, CompileOptions options) => Signed(() =>
    {
        var views = new HashSet<string>(program.Views.Select(v => v.Name), StringComparer.Ordinal);
        var compiled = SqlProgram.Compile(program.Statements.ToList(), views, options: options);
        var oracle = new BatchOracle(program);
        for (var t = 0; t < program.Ticks.Count; t++)
        {
            foreach (var push in program.Ticks[t])
            {
                compiled.Table(push.Table).Push(push.Changes);
                oracle.Push(push.Table, push.Changes);
            }

            compiled.Step();
            foreach (var v in views)
            {
                Assert.Equal(Show(oracle.View(v)), Show(Cells.Canonical(compiled.Outputs[v].CurrentView)));
            }
        }

        return 0;
    });

    private static string Show(SortedDictionary<string, long> rows) => string.Join(" ", rows.Select(kv => $"{kv.Key}x{kv.Value}"));

    private static T Signed<T>(Func<T> body)
    {
        SignedInputsMode.Enabled = true;
        try
        {
            return body();
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    private static JoinPlan FindJoin(LogicalPlan plan) => plan switch
    {
        JoinPlan j => j,
        AggregatePlan a => FindJoin(a.Input),
        ProjectPlan p => FindJoin(p.Input),
        FilterPlan f => FindJoin(f.Input),
        _ => throw new InvalidOperationException("no JoinPlan found"),
    };

    private static AggregatePlan FindAggregate(LogicalPlan plan) => plan switch
    {
        AggregatePlan a => a,
        ProjectPlan p => FindAggregate(p.Input),
        FilterPlan f => FindAggregate(f.Input),
        _ => throw new InvalidOperationException("no AggregatePlan found"),
    };
}
