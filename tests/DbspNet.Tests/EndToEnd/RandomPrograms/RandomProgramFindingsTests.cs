// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// Regression tests for the divergences the random-program oracles found (docs/design-robustness.md,
/// Phase 1). Each names the program that found it; each fails with its fix undone.
/// </summary>
public sealed class RandomProgramFindingsTests
{
    private static object Dec(string text) => TypeFamily.ByName("decimal").XValues
        .Single(v => Cells.Key(v) == Cells.Key(Clast.DatabaseDecimal.Text.DecimalText.ParseDecimal128(
            text.AsSpan(), Clast.DatabaseDecimal.DecimalType.Numeric(9, 2))));

    /// <summary>Every compile of <paramref name="sql"/> over <paramref name="ddl"/> after one push: the serial
    /// program, the single query, the typed query (when it compiles), and the batch oracle.</summary>
    private static Dictionary<string, SortedDictionary<string, long>> RunAll(
        string[] ddl, string sql, string table, (object?[] Row, long Weight)[] rows)
    {
        var results = new Dictionary<string, SortedDictionary<string, long>>(StringComparer.Ordinal);
        var program = SqlProgram.Compile([.. ddl, "CREATE VIEW v AS " + sql], new HashSet<string> { "v" });
        program.Table(table).Push(rows);
        program.Step();
        results["program"] = Cells.Canonical(program.Outputs["v"].CurrentView);

        var plan = SingleQueryEngine.Resolve(ddl, sql);
        var query = PlanToCircuit.Compile(PlanOptimizer.Optimize(plan));
        query.Table(table).Push(rows);
        query.Step();
        results["query"] = Cells.Canonical(query.Current);

        if (TypedPlanCompiler.TryCompile(PlanOptimizer.Optimize(plan), out var typed))
        {
            typed!.Table(table).Push(rows);
            typed.Step();
            results["typed"] = Cells.Canonical(typed.Current);
        }

        var state = ZSet<StructuralRow, Z64>.Empty;
        foreach (var (row, w) in rows)
        {
            state += ZSet.Singleton(new StructuralRow(row), new Z64(w));
        }

        var tables = new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal) { [table] = state };
        results["batch"] = Cells.Canonical(BatchPlanEvaluator.Evaluate(
            plan, new BatchEvalContext(tables, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>())));
        return results;
    }

    private static void AllEqual(Dictionary<string, SortedDictionary<string, long>> results, params string[] expected)
    {
        var want = string.Join(" ", expected);
        foreach (var (engine, got) in results)
        {
            Assert.Equal(want, string.Join(" ", got.Select(kv => $"{kv.Key}x{kv.Value}")));
            _ = engine;
        }
    }

    /// <summary>Unary minus on a DECIMAL failed to compile on both expression compilers ("The unary
    /// operator Negate is not defined for the type Decimal128"): Decimal128 has no operator, so the
    /// negation goes through DecimalRuntime.Negate. Found by decimal programs (seed 81 of the first sweep),
    /// and by every double program with a negative literal such as -1.5, which parses as DECIMAL.</summary>
    [Fact]
    public void DecimalNegation_Compiles_OnEveryPath()
    {
        string[] ddl = ["CREATE TABLE t (k INT, x DECIMAL(9,2))"];
        var results = RunAll(ddl, "SELECT k, -x AS n, x * -1.5 AS m FROM t", "t",
            [([1, Dec("1.25")], 1), ([2, Dec("-12.50")], 1), ([3, null], 1)]);
        Assert.Contains("typed", results.Keys);
        AllEqual(results,
            "(n1, Decimal128:-125, Decimal128:-1875)x1",
            "(n2, Decimal128:1250, Decimal128:18750)x1",
            "(n3, ∅, ∅)x1");
    }

    /// <summary>An ordering comparison of two BOOLEANs (x &lt; y) failed to compile on both expression
    /// compilers ("The binary operator LessThan is not defined for the types Boolean and Boolean"). SQL
    /// orders FALSE before TRUE, as bool.CompareTo does. Found by boolean programs.</summary>
    [Fact]
    public void BooleanOrderingComparison_Compiles_OnEveryPath_FalseBeforeTrue()
    {
        string[] ddl = ["CREATE TABLE t (k INT, x BOOLEAN, y BOOLEAN)"];
        var results = RunAll(ddl, "SELECT k, x < y AS lt, x >= y AS ge FROM t WHERE x <= y OR y IS NULL", "t",
            [([1, false, true], 1), ([2, true, false], 1), ([3, true, true], 1), ([4, false, null], 1)]);
        Assert.Contains("typed", results.Keys);
        AllEqual(results,
            "(n1, true, false)x1",
            "(n3, false, true)x1",
            "(n4, ∅, ∅)x1");
    }

    /// <summary>
    /// A window aggregate over a frame whose weights sum to zero (a row retracted that was never
    /// inserted, beside one inserted) was NULL in every aggregate column, COUNT included, though
    /// COUNT is NOT NULL: the serial program and the batch oracle emitted that NULL, while the
    /// single-query compile's output codec read it as 0. A count of a frame that holds nothing is 0;
    /// the other aggregates stay NULL. Found by signed int programs (seeds 450, 1378 of the second sweep).
    /// </summary>
    [Fact]
    public void WindowCount_OverAFrameOfZeroWeight_IsZero_NotNull()
    {
        string[] ddl = ["CREATE TABLE a (k INT, x INT, y BIGINT)"];
        (object?[], long)[] rows = [([3, -1, 2L], 1), ([3, 0, 1L], -1)];
        SignedInputsMode.Enabled = true;
        try
        {
            AllEqual(RunAll(ddl, "SELECT k, x, COUNT(y) OVER (PARTITION BY k ORDER BY x) AS c, COUNT(*) OVER (PARTITION BY k ORDER BY x) AS n FROM a", "a", rows),
                "(n3, n-1, n1, n1)x1",
                "(n3, n0, n0, n0)x-1");
            AllEqual(RunAll(ddl, "SELECT k, x, SUM(y) OVER (PARTITION BY k ORDER BY x) AS s FROM a", "a", rows),
                "(n3, n-1, n2)x1",
                "(n3, n0, ∅)x-1");
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    /// <summary>
    /// -0.0 and 0.0 are one value under row equality, and a Z-set keeps whichever it saw first, so
    /// the batch oracle's table held (1, -0.0) twice while the incremental program cast each tick's
    /// row on its own: CAST(x AS VARCHAR) gave '-0' then '0' against the oracle's '-0' twice. Text
    /// now renders equal values equally (-0.0 as 0.0, which Feldera's ryu would print "-0.0"; a
    /// dialect difference, docs/design-robustness.md): CAST, and the cast fused into CONCAT_WS / MD5. Found by double
    /// programs (seed 48103950830, the first nightly, x64 and arm64).
    /// </summary>
    [Theory]
    [InlineData("CAST(x AS VARCHAR)")]
    [InlineData("CAST(x AS VARCHAR) || ''")]
    [InlineData("CONCAT_WS('-', CAST(x AS VARCHAR))")]
    [InlineData("CAST(CAST(x AS REAL) AS VARCHAR)")]
    public void NegativeZero_RendersAsZero_SoTextIsTheSameForEqualValues(string expression)
    {
        string[] ddl = ["CREATE TABLE a (k INT, x DOUBLE)"];
        var sql = $"SELECT k, {expression} AS e FROM a";
        AllEqual(RunAll(ddl, sql, "a", [([1, -0.0], 1), ([1, 0.0], 1)]), "(n1, s'0.0')x2");

        // Two ticks, -0.0 first: each tick's delta is rendered on its own.
        var program = SqlProgram.Compile([.. ddl, "CREATE VIEW v AS " + sql], new HashSet<string> { "v" });
        program.Table("a").Push([([1, -0.0], 1L)]);
        program.Step();
        program.Table("a").Push([([1, 0.0], 1L)]);
        program.Step();
        Assert.Equal("(n1, s'0.0')x2", string.Join(" ", Cells.Canonical(program.Outputs["v"].CurrentView).Select(kv => $"{kv.Key}x{kv.Value}")));
    }

    /// <summary>
    /// DOUBLE and REAL division followed IEEE, so <c>1 / x</c> was -Infinity for -0.0 and +Infinity for
    /// 0.0. The two are one value under row equality and a Z-set keeps whichever it saw first, so the
    /// batch oracle (whose table held (1, -0.0) twice) and the incremental program (each tick divided on
    /// its own) disagreed, as CAST did before the test above. A -0.0 divisor now divides as +0.0 (#23), also
    /// where POWER divides: with a negative exponent.
    /// </summary>
    [Theory]
    [InlineData("1e0 / x")]
    [InlineData("CAST(-2 AS REAL) / CAST(x AS REAL)")]
    [InlineData("POWER(x, -1)")]
    [InlineData("POWER(x, -3e0)")]
    public void NegativeZeroDivisor_DividesAsZero_SoTheQuotientIsTheSameForEqualValues(string expression)
    {
        string[] ddl = ["CREATE TABLE a (k INT, x DOUBLE)"];
        var sql = $"SELECT k, {expression} AS e FROM a";
        var isDouble = !expression.Contains("REAL", StringComparison.Ordinal);
        var inf = isDouble ? "dInfinity" : "f-Infinity";
        var results = RunAll(ddl, sql, "a", [([1, -0.0], 1), ([1, 0.0], 1)]);
        Assert.Equal(isDouble, results.ContainsKey("typed")); // the typed compiler takes no REAL cast
        AllEqual(results, $"(n1, {inf})x2");

        // Two ticks, -0.0 first: each tick's delta is divided on its own.
        var program = SqlProgram.Compile([.. ddl, "CREATE VIEW v AS " + sql], new HashSet<string> { "v" });
        program.Table("a").Push([([1, -0.0], 1L)]);
        program.Step();
        program.Table("a").Push([([1, 0.0], 1L)]);
        program.Step();
        Assert.Equal($"(n1, {inf})x2", string.Join(" ", Cells.Canonical(program.Outputs["v"].CurrentView).Select(kv => $"{kv.Key}x{kv.Value}")));
    }

    /// <summary>
    /// SIGN cast its argument to DOUBLE, called Math.Sign and returned INTEGER, so SIGN(NaN) threw and
    /// failed the step (double programs, an agreed error in every engine). SIGN now takes its argument's
    /// type, as Calcite (ReturnTypes.ARG0) and Feldera: -1, 0 or 1 in INTEGER, BIGINT, REAL, DOUBLE or the
    /// argument's DECIMAL(p, s), and NaN for NaN (#24).
    /// </summary>
    [Fact]
    public void Sign_TakesItsArgumentsType_AndNaNIsNaN()
    {
        string[] ddl = ["CREATE TABLE a (k INT, x DOUBLE, i INT, b BIGINT, d DECIMAL(9,2))"];
        const string sql = "SELECT k, SIGN(x) AS sx, SIGN(i) AS si, SIGN(b) AS sb, SIGN(d) AS sd FROM a";
        var results = RunAll(ddl, sql, "a",
        [
            ([1, double.NaN, -5, -5L, Dec("-12.50")], 1),
            ([2, -0.0, 0, 0L, Dec("0.00")], 1),
            ([3, double.NegativeInfinity, 7, long.MaxValue, Dec("1.25")], 1),
            ([4, 2.5, null, null, null], 1),
        ]);
        Assert.Contains("typed", results.Keys);
        AllEqual(results,
            "(n1, dNaN, n-1, n-1, Decimal128:-100)x1",
            "(n2, d0, n0, n0, Decimal128:0)x1",
            "(n3, d-1, n1, n1, Decimal128:100)x1",
            "(n4, d1, ∅, ∅, ∅)x1");
        Assert.Equal(
            ["INTEGER", "DOUBLE PRECISION", "INTEGER", "BIGINT", "DECIMAL(9,2)"],
            SingleQueryEngine.Resolve(ddl, sql).Schema.Columns.Select(c => c.Type.Name).ToArray());

        // REAL (the typed compiler takes no REAL cast; the others still agree).
        const string real = "SELECT k, SIGN(CAST(x AS REAL)) AS sr FROM a";
        AllEqual(RunAll(ddl, real, "a", [([1, double.NaN, 0, 0L, null], 1), ([2, -0.0, 0, 0L, null], 1), ([3, -3.5, 0, 0L, null], 1)]),
            "(n1, fNaN)x1", "(n2, f0)x1", "(n3, f-1)x1");
        Assert.Equal("REAL", SingleQueryEngine.Resolve(ddl, real).Schema.Columns[1].Type.Name);
    }

    /// <summary>A DECIMAL(p, p) cannot hold 1, so SIGN of a nonzero value there is an overflow (Feldera's
    /// conversion back to SqlDecimal&lt;P, S&gt; panics); SIGN of zero is zero.</summary>
    [Fact]
    public void Sign_OfANonzeroDecimalWithNoIntegerDigits_Overflows()
    {
        string[] ddl = ["CREATE TABLE a (k INT, d DECIMAL(4,4))"];
        var program = SqlProgram.Compile([.. ddl, "CREATE VIEW v AS SELECT k, SIGN(d) AS s FROM a"], new HashSet<string> { "v" });
        program.Table("a").Push([([1, Clast.DatabaseDecimal.Text.DecimalText.ParseDecimal128("0".AsSpan(), Clast.DatabaseDecimal.DecimalType.Numeric(4, 4))], 1L)]);
        program.Step();
        Assert.Equal("(n1, Decimal128:0)x1", string.Join(" ", Cells.Canonical(program.Outputs["v"].CurrentView).Select(kv => $"{kv.Key}x{kv.Value}")));
        program.Table("a").Push([([2, Clast.DatabaseDecimal.Text.DecimalText.ParseDecimal128("0.5".AsSpan(), Clast.DatabaseDecimal.DecimalType.Numeric(4, 4))], 1L)]);
        Assert.ThrowsAny<OverflowException>(program.Step);
    }

    /// <summary>
    /// Under DBSPNET_SIGNED_INPUTS the exact COUNT(DISTINCT), MIN, MAX and NULLable SUM tested whether
    /// some row carrying a value has positive (non-zero) weight. Pruning a join input below such an
    /// aggregate merged two join rows that differ only in a pruned column, at +1 and -1, so the value
    /// vanished: the optimized program disagreed with the batch oracle over the unoptimized plan.
    /// Found by signed double and decimal programs (seeds 157, 1142) for COUNT(DISTINCT) and an int
    /// program (seed 502545) for SUM. PR #22 stopped the pruning; #25 (2026-12-10) decided presence
    /// per value instead, so the written plan gives the pruned plan's answer (w=7 and y=10 net 0), and
    /// the pruning is back.
    /// </summary>
    [Theory]
    [InlineData("SELECT a.k, COUNT(DISTINCT b.w) AS dw FROM a JOIN b ON a.x = b.x GROUP BY a.k", "(n2, n1)x1")]
    [InlineData("SELECT a.k, SUM(a.y) AS s, COUNT(*) AS c FROM a JOIN b ON a.x = b.x GROUP BY a.k", "(n2, ∅, n1)x1")]
    public void SignedInputs_AggregateOverAJoin_MatchesTheBatchOracle(string sql, string expected)
    {
        string[] ddl =
        [
            "CREATE TABLE a (k INT, x INT, y INT, z INT)",
            "CREATE TABLE b (k INT, x INT, w INT)",
        ];

        // a1 and a2 differ only in z, which no consumer reads; a2 was never inserted. a3 keeps the group.
        (object?[], long)[] a = [([2, 5, 10, 0], 1), ([2, 5, 10, 1], -1), ([2, 6, null, 0], 1)];
        (object?[], long)[] b = [([0, 5, 7], 1), ([0, 6, 8], 1)];
        SignedInputsMode.Enabled = true;
        try
        {
            var plan = SingleQueryEngine.Resolve(ddl, sql);
            var tables = new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal)
            {
                ["a"] = ZSet.FromEntries(a.Select(r => (new StructuralRow(r.Item1), new Z64(r.Item2)))),
                ["b"] = ZSet.FromEntries(b.Select(r => (new StructuralRow(r.Item1), new Z64(r.Item2)))),
            };
            var batch = Cells.Canonical(BatchPlanEvaluator.Evaluate(
                plan, new BatchEvalContext(tables, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>())));
            Assert.Equal(expected, string.Join(" ", batch.Select(kv => $"{kv.Key}x{kv.Value}")));

            var program = SqlProgram.Compile([.. ddl, "CREATE VIEW v AS " + sql], new HashSet<string> { "v" });
            program.Table("a").Push(a);
            program.Table("b").Push(b);
            program.Step();
            Assert.Equal(expected, string.Join(" ", Cells.Canonical(program.Outputs["v"].CurrentView).Select(kv => $"{kv.Key}x{kv.Value}")));
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    // ---- Found by the DuckDB reference oracle (docs/design-robustness.md, Phase 1, oracle 3) ----

    private static RandomProgram Program(string family, string sql, params IReadOnlyList<Push>[] ticks) =>
        new(TypeFamily.ByName(family), 0, Signed: false, [new ProgramView("v1", sql, sql)], ticks);

    private static Push A(params object?[][] rows) => new("a", [.. rows.Select(r => (r, 1L))]);

    private static Push B(params object?[][] rows) => new("b", [.. rows.Select(r => (r, 1L))]);

    private static Push Delete(Push push) => push with { Changes = [.. push.Changes.Select(c => (c.Row, -c.Weight))] };

    /// <summary>The batch oracle's v1 after every tick.</summary>
    private static string Final(RandomProgram program)
    {
        var oracle = new BatchOracle(program);
        foreach (var push in program.Ticks.SelectMany(t => t))
        {
            oracle.Push(push.Table, push.Changes);
        }

        return string.Join(" ", oracle.View("v1").Select(kv => $"{kv.Key}x{kv.Value}"));
    }

    /// <summary>Every incremental engine (W=1 and W=3, structural and typed) equals the batch oracle after
    /// every tick, and the batch oracle equals DuckDB at the end (<paramref name="duck"/>: the view is
    /// compared, not left out as a dialect difference).</summary>
    private static void AllAgree(RandomProgram program, bool duck = true)
    {
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.Null(o.Divergence);
        Assert.Null(o.AgreedError);
        var d = DuckDbReference.Run(program);
        Assert.Null(d.Divergence);
        Assert.Equal(duck ? 1 : 0, d.Compared);
    }

    /// <summary>
    /// An aggregate without GROUP BY over no rows had no row; SQL (and Feldera's AggregateZero,
    /// ExpandAggregateZero) gives one: COUNT 0, every other aggregate NULL. Now every compile adds the
    /// empty-set row while the aggregate has none, and a runner that has not stepped takes a start tick,
    /// so the row is there from the first batch. Found by every family (about 1 in 12 programs).
    /// </summary>
    [Fact]
    public async Task EmptyGlobalAggregate_HasTheEmptySetRow()
    {
        var row = A([1, 5, 7L, 0]);
        var program = Program("int", "SELECT COUNT(*) AS n, SUM(x) AS s, MAX(y) AS m FROM a", [], [row], [Delete(row)]);
        Assert.Equal("(n0, ∅, ∅)x1", Final(program));
        AllAgree(program);
        Assert.Null((await RunnerOracle.RunAsync(program, workers: 2)).Divergence);
    }

    /// <summary>BOOLEAN to text gave .NET's "True"; Feldera's cast_to_s_b gives "TRUE". Found by boolean
    /// programs (11 of 2,000).</summary>
    [Fact]
    public void BooleanText_IsUpperCase()
    {
        var program = Program("boolean", "SELECT k, CAST(x AS VARCHAR) AS e FROM a", [A([1, true, null, 0], [2, false, null, 0])]);
        Assert.Equal("(n1, s'TRUE')x1 (n2, s'FALSE')x1", Final(program));
        AllAgree(program);
    }

    /// <summary>INTEGER arithmetic wrapped on overflow (docs/skipped.md says v1 is checked); Feldera and
    /// DuckDB both fail. Now +, -, * and unary minus are checked on both expression compilers. Found by
    /// int programs.</summary>
    [Theory]
    [InlineData("x * 2", int.MaxValue)]
    [InlineData("x + 1", int.MaxValue)]
    [InlineData("x - 1", int.MinValue)]
    [InlineData("-x", int.MinValue)]
    public void IntegerOverflow_Fails(string expression, int x)
    {
        var program = Program("int", $"SELECT k, {expression} AS e FROM a", [A([1, x, 0L, 0])]);
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.Null(o.Divergence);
        Assert.StartsWith("OverflowException", o.AgreedError, StringComparison.Ordinal);
        var d = DuckDbReference.Run(program);
        Assert.Null(d.Divergence);
        Assert.Equal(1, d.BothFailed);
    }

    /// <summary>
    /// <c>NULL NOT IN (empty)</c> is TRUE, as for any probe: no comparison is made. The resolver's NOT IN
    /// filter dropped it, and the anti-join under it dropped every NULL-keyed row, which also made a
    /// correlated NOT EXISTS FALSE for a NULL correlation key (it is TRUE: nothing matches NULL). Found by
    /// every family.
    /// </summary>
    [Fact]
    public void NullNotInAnEmptySubquery_IsTrue()
    {
        // The subquery has rows (one NULL), then none: the NULL probe drops, then passes.
        var b = B([1, 7, 0], [9, null, 0]);
        var program = Program("int", "SELECT k, x FROM a WHERE x NOT IN (SELECT x FROM b)",
            [A([1, null, 0L, 0], [2, 5, 0L, 0]), b], [Delete(b)]);
        Assert.Equal("(n1, ∅)x1 (n2, n5)x1", Final(program));
        AllAgree(program);
    }

    [Fact]
    public void CorrelatedNotExists_KeepsANullCorrelationKey()
    {
        var program = Program("int", "SELECT k, x FROM a WHERE NOT EXISTS (SELECT b.w FROM b WHERE b.k = a.k)",
            [A([1, 4, 0L, 0], [2, 5, 0L, 0], [null, 6, 0L, 0]), B([1, 7, 0])]);
        Assert.Equal("(n2, n5)x1 (∅, n6)x1", Final(program));
        AllAgree(program);
    }

    /// <summary>DOUBLE and REAL to text used .NET's round-trip format ("1E+300", "∞"); Feldera's
    /// cast_to_s_fp uses ryu: shortest round-trip digits, plain up to 16 (REAL: 13) integer digits with a
    /// ".0" and down to 0.00001 (REAL: 0.000001), else an exponent with no "+". Found by double programs. DuckDB spells these differently (the
    /// double-text dialect difference), so this checks the text directly.</summary>
    [Fact]
    public void DoubleText_IsRyus()
    {
        (double X, string Double, string Real)[] cases =
        [
            (3.0, "3.0", "3.0"), (0.1, "0.1", "0.1"), (1e30, "1e30", "1e30"), (double.NaN, "NaN", "NaN"),
            (double.PositiveInfinity, "inf", "inf"), (double.NegativeInfinity, "-inf", "-inf"), (1e-7, "1e-7", "1e-7"),
            (1e16, "1e16", "1e16"), (1e15, "1000000000000000.0", "1e15"), (123456789.0, "123456789.0", "123456790.0"),
            (0.0001, "0.0001", "0.0001"), (1e-6, "1e-6", "0.000001"), (-2.5, "-2.5", "-2.5"),
        ];
        var program = Program("double", "SELECT k, CAST(x AS VARCHAR) AS e, CAST(CAST(x AS REAL) AS VARCHAR) AS r FROM a",
            [A([.. cases.Select((c, i) => new object?[] { i, c.X, 0.0, 0 })])]);
        Assert.Equal(
            string.Join(" ", cases.Select((c, i) => $"(n{i}, s'{c.Double}', s'{c.Real}')x1").Order(StringComparer.Ordinal)),
            Final(program));
        AllAgree(program, duck: false);
    }

    /// <summary>
    /// A RANGE window put a NULL order key at the low end of the value space whatever the sort, so under
    /// the default ASC NULLS LAST a NULL row's frame was the NULLs alone and every other row's frame held
    /// the NULLs; a bounded frame's arithmetic could also overflow at that end. Now a NULL sits at the end
    /// it sorts to, and the frame bounds saturate (the NULL rows' own bounds sit at that end: DESC and
    /// NULLS FIRST overflowed without it). Found by int and temporal programs.
    /// </summary>
    [Theory]
    [InlineData("ORDER BY x")]
    [InlineData("ORDER BY x DESC")]
    [InlineData("ORDER BY x NULLS FIRST")]
    [InlineData("ORDER BY x DESC NULLS LAST")]
    [InlineData("ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW")]
    [InlineData("ORDER BY x DESC RANGE BETWEEN 1 PRECEDING AND CURRENT ROW")]
    [InlineData("ORDER BY x NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW")]
    public void RangeWindow_PutsNullKeysWhereTheySort(string order)
    {
        var program = Program("int", $"SELECT k, x, SUM(y) OVER (PARTITION BY k {order}) AS s FROM a",
            [A([1, null, 100L, 0], [1, 1, 1L, 0], [1, 2, 10L, 0], [1, 4, 1000L, 0], [1, -3, 10000L, 0], [1, null, 100000L, 0])]);
        AllAgree(program);
    }

    /// <summary>
    /// A NULL RANGE key's order value is an end of the long range, which a real BIGINT can hold too:
    /// a NULL and a real long.MaxValue (or MinValue) were one peer group, and a NULL row's bounded
    /// frame reached real values within the offset of the end. Now a NULL is its own peer group just
    /// outside every value. Expected values are worked by hand (the batch oracle changed too):
    /// x is 1 at y = MIN, 1000 at 0, 10 at MAX and 100 at NULL. DuckDB is left out: its RANGE offset
    /// arithmetic overflows at the BIGINT ends. Found by Copilot's review of this PR.
    /// </summary>
    [Theory]
    [InlineData("ORDER BY y NULLS LAST", "MIN:1 0:1001 MAX:1011 NULL:1111", false)]
    [InlineData("ORDER BY y NULLS FIRST", "MIN:101 0:1101 MAX:1111 NULL:100", false)]
    [InlineData("ORDER BY y DESC NULLS FIRST", "MIN:1111 0:1110 MAX:110 NULL:100", false)]
    [InlineData("ORDER BY y DESC NULLS LAST", "MIN:1011 0:1010 MAX:10 NULL:1111", false)]
    [InlineData("ORDER BY y NULLS LAST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", "MIN:1 0:1000 MAX:10 NULL:100", false)]
    [InlineData("ORDER BY y NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", "MIN:1 0:1000 MAX:10 NULL:100", false)]
    [InlineData("ORDER BY y DESC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", "MIN:1 0:1000 MAX:10 NULL:100", false)]
    [InlineData("ORDER BY y DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", "MIN:1 0:1000 MAX:10 NULL:100", false)]
    [InlineData("ORDER BY y NULLS LAST", "MIN:1 0:1001 MAX:1011 NULL:1111", true)]
    [InlineData("ORDER BY y NULLS FIRST", "MIN:101 0:1101 MAX:1111 NULL:100", true)]
    [InlineData("ORDER BY y DESC NULLS FIRST", "MIN:1111 0:1110 MAX:110 NULL:100", true)]
    [InlineData("ORDER BY y DESC NULLS LAST", "MIN:1011 0:1010 MAX:10 NULL:1111", true)]
    [InlineData("ORDER BY y NULLS LAST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", "MIN:1 0:1000 MAX:10 NULL:100", true)]
    [InlineData("ORDER BY y NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", "MIN:1 0:1000 MAX:10 NULL:100", true)]
    [InlineData("ORDER BY y DESC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", "MIN:1 0:1000 MAX:10 NULL:100", true)]
    [InlineData("ORDER BY y DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", "MIN:1 0:1000 MAX:10 NULL:100", true)]
    // COUNT combines exactly, so chunked ascending running frames take the partial-aggregate path.
    [InlineData("ORDER BY y NULLS LAST", "MIN:1 0:2 MAX:3 NULL:4", true, "COUNT(x)")]
    [InlineData("ORDER BY y NULLS FIRST", "MIN:2 0:3 MAX:4 NULL:1", true, "COUNT(x)")]
    public void RangeWindow_NullKey_IsNotAPeerOfTheBigintEnds(string order, string expected, bool chunked, string aggregate = "SUM(x)")
    {
        // chunked: the window state as blocks, every partition promoted to ordered chunks of two rows
        // (OrderedPartitionStore), whose rows are ordered by the same (value, tie) rule.
        using var blocks = chunked ? TraceBlocksMode.Use(join: false, window: true) : null;
        using var chunks = chunked ? TraceBlocksMode.UseChunks(promoteRows: 2, chunkRows: 2) : null;
        var program = Program("int", $"SELECT k, y, {aggregate} OVER (PARTITION BY k {order}) AS s FROM a",
            [A([1, 1, long.MinValue, 0], [1, 1000, 0L, 0], [1, 10, long.MaxValue, 0], [1, 100, null, 0])],
            [A([2, 5, 0L, 0])]); // a second tick, so the incremental state is read again
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.Null(o.AgreedError);

        var oracle = new BatchOracle(program);
        foreach (var push in program.Ticks.SelectMany(t => t))
        {
            oracle.Push(push.Table, push.Changes);
        }

        string Name(object? y) => y switch { null => "NULL", long.MinValue => "MIN", long.MaxValue => "MAX", _ => $"{y}" };
        var got = oracle.Evaluate("v1").Select(kv => kv.Key)
            .Where(r => (int)r[0]! == 1)
            .OrderBy(r => r[1] is null ? 3 : (long)r[1]! == long.MinValue ? 0 : (long)r[1]! == 0 ? 1 : 2)
            .Select(r => $"{Name(r[1])}:{r[2]}");
        Assert.Equal(expected, string.Join(" ", got));
    }

    /// <summary>
    /// DOUBLE comparisons and orders were IEEE's and .NET's: NaN unequal to itself and unordered in
    /// comparisons, and below everything in MIN / MAX / ORDER BY / GREATEST. Feldera's F64 (an
    /// OrderedFloat) and DuckDB put NaN equal to itself and above every value, +Infinity included; so does
    /// SqlValueOrder now, everywhere a double is compared. Found by double programs.
    /// </summary>
    [Theory]
    [InlineData("SELECT k, MAX(x) AS m, MIN(y) AS n FROM a GROUP BY k")]
    [InlineData("SELECT k, x FROM a WHERE x > y")]
    [InlineData("SELECT k, x FROM a WHERE x = x")]
    [InlineData("SELECT k, x FROM a WHERE x <> y")]
    [InlineData("SELECT k, GREATEST(x, y) AS g, LEAST(x, y) AS l FROM a")]
    [InlineData("SELECT k, x FROM a ORDER BY x DESC LIMIT 2")]
    [InlineData("SELECT k, x, y FROM a WHERE x IN (SELECT y FROM a)")]
    public void NaN_IsEqualToItself_AndAboveEveryValue(string sql)
    {
        var program = Program("double", sql,
            [A([1, double.NaN, 2.0, 0], [1, 5.0, double.NaN, 0], [2, double.PositiveInfinity, double.NaN, 0], [2, 1.0, 1.0, 0])]);
        AllAgree(program);
    }

    /// <summary>
    /// The typed MIN / MAX under every state kind, not just the default: the legacy kind's nullable
    /// variant kept its active values in a SortedSet with .NET's order (NaN below everything), so
    /// MIN was NaN and MAX 5. Found by Copilot's review of this PR. Tick 1 retracts a row, so the
    /// incremental state, not just a first fold, is read.
    /// </summary>
    [Theory]
    [InlineData("Legacy")]
    [InlineData("RescanOnly")]
    [InlineData("Hybrid")]
    public void NaN_MinMax_UnderEveryTypedStateKind(string kind)
    {
        var previous = CompactAggregatorStateMode.MinMax;
        CompactAggregatorStateMode.MinMax = Enum.Parse<MinMaxStateKind>(kind);
        try
        {
            var rows = A([1, double.NaN, 2.0, 0], [1, 5.0, double.NaN, 0], [1, 3.0, 1.0, 0]);
            var program = Program("double", "SELECT k, MAX(x) AS m, MIN(x) AS n, MIN(y) AS o, MAX(y) AS p FROM a GROUP BY k",
                [rows], [A([1, 7.0, 0.5, 0]), Delete(A([1, 3.0, 1.0, 0]))]);
            AllAgree(program);
        }
        finally
        {
            CompactAggregatorStateMode.MinMax = previous;
        }
    }

    /// <summary>
    /// With INTEGER arithmetic checked, a join residual overflowed on a pair that exists in neither
    /// state: tick 1 deletes a's row and inserts c's, and the incremental join forms (old a, new c) at
    /// +1 and (deleted a, new c) at -1. Every incremental engine failed the step; the batch oracle,
    /// which never forms the pair, did not. A residual's data error is now held against its pair and
    /// raised only if the step's weights for the pair do not cancel (DeferredResidualErrors). Found by
    /// the first nightly run of this PR (int, seed 48205535388, x64 and arm64).
    /// </summary>
    [Theory]
    [InlineData("JOIN", false)]
    [InlineData("LEFT JOIN", false)]
    [InlineData("RIGHT JOIN", false)]
    [InlineData("FULL JOIN", false)]
    [InlineData("JOIN", true)]
    [InlineData("LEFT JOIN", true)]
    [InlineData("FULL JOIN", true)]
    public void JoinResidual_ErrorOnAPairThatNeverExists_DoesNotFailTheStep(string join, bool mirrored)
    {
        var sql = $"SELECT a.k, a.x, c.x AS cx FROM a {join} c ON a.k = c.k AND a.x + c.x > -1";
        var small = A([0, 1, -3L, 0]);
        var big = new Push("c", [(new object?[] { 0, int.MaxValue }, 1L)]);
        var program = mirrored
            ? Program("int", sql, [big], [Delete(big), small])
            : Program("int", sql, [small], [big, Delete(small)]);
        AllAgree(program);
    }

    /// <summary>The pair is real (both rows stay), so the error is too: every engine fails the step.</summary>
    [Theory]
    [InlineData("JOIN")]
    [InlineData("LEFT JOIN")]
    [InlineData("FULL JOIN")]
    public void JoinResidual_ErrorOnARealPair_FailsTheStep(string join)
    {
        var sql = $"SELECT a.k, a.x, c.x AS cx FROM a {join} c ON a.k = c.k AND a.x + c.x > -1";
        var program = Program("int", sql, [A([0, 1, -3L, 0])], [new Push("c", [(new object?[] { 0, int.MaxValue }, 1L)])]);
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.Null(o.Divergence);
        Assert.StartsWith("OverflowException", o.AgreedError, StringComparison.Ordinal);
    }

    /// <summary>
    /// Under SIGNED_INPUTS, a delete of a row that was never inserted leaves it in the new state at
    /// weight -1: a delta row is never absent from both states, since its weights there differ. So
    /// its pair with a's row is a real pair, which the batch plan joins too, and an error on it is
    /// the step's in every engine, including outer-join padding's direct residual calls (Copilot's
    /// review of #28 asked whether padding needed the deferral for it; it does not).
    /// </summary>
    [Theory]
    [InlineData("JOIN")]
    [InlineData("LEFT JOIN")]
    [InlineData("RIGHT JOIN")]
    [InlineData("FULL JOIN")]
    public void SignedInputs_JoinResidual_ErrorOnADeleteNeverInserted_FailsTheStepEverywhere(string join)
    {
        var sql = $"SELECT a.k, a.x, c.x AS cx FROM a {join} c ON a.k = c.k AND a.x + c.x > -1";
        var program = new RandomProgram(TypeFamily.ByName("int"), 0, Signed: true, [new ProgramView("v1", sql, sql)],
            [[A([0, 1, 0L, 0])], [new Push("c", [(new object?[] { 0, int.MaxValue }, -1L)])]]);
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.StartsWith("OverflowException", o.AgreedError, StringComparison.Ordinal);
    }

    /// <summary>
    /// A real pair whose error only the joined-rows pass sees: one tick inserts a's (0, -5) and (0, 1)
    /// and c's (0, 5) and (0, MAX). Only (0, 1) with MAX overflows, and each of those rows has a passing
    /// partner, so padding's match checks can stop before they reach the failing pair; the error held
    /// by the joined-rows pass must still be raised at the end of the step. Each row order is run,
    /// since which partner a match check meets first follows the trace.
    /// </summary>
    [Theory]
    [InlineData("LEFT JOIN", false, false)]
    [InlineData("LEFT JOIN", false, true)]
    [InlineData("LEFT JOIN", true, false)]
    [InlineData("LEFT JOIN", true, true)]
    [InlineData("FULL JOIN", false, false)]
    [InlineData("FULL JOIN", false, true)]
    [InlineData("FULL JOIN", true, false)]
    [InlineData("FULL JOIN", true, true)]
    public void OuterJoinResidual_ErrorOnARealPair_FailsTheStep_WhenPaddingMatchesElsewhere(string join, bool failingAFirst, bool failingCFirst)
    {
        var sql = $"SELECT a.k, a.x, c.x AS cx FROM a {join} c ON a.k = c.k AND a.x + c.x > -1";
        object?[] aPass = [0, -5, 0L, 0], aFail = [0, 1, 0L, 0];
        object?[] cPass = [0, 5], cFail = [0, int.MaxValue];
        var a = new Push("a", failingAFirst ? [(aFail, 1L), (aPass, 1L)] : [(aPass, 1L), (aFail, 1L)]);
        var c = new Push("c", failingCFirst ? [(cFail, 1L), (cPass, 1L)] : [(cPass, 1L), (cFail, 1L)]);
        var o = ProgramOracle.Run(Program("int", sql, [a, c]), workers: 3);
        Assert.Null(o.Divergence);
        Assert.StartsWith("OverflowException", o.AgreedError, StringComparison.Ordinal);
    }

    /// <summary>
    /// Under SIGNED_INPUTS, join column pruning collapsed rows that differ only in a pruned column:
    /// a's (0, MAX, -3, 0) at +1 and (0, MAX, 1, 0) at -1 (never inserted) narrow to (0, MAX) at
    /// weight 0, so the engines never evaluated the residual or the projection on them, while the
    /// plan as written (and the batch oracle) joins both rows and overflows. As with the presence
    /// aggregates (#25), the optimized plan must give the written plan's result: under signed
    /// inputs a join whose residual, or whose parent's expressions, can raise a data error is not
    /// pruned, and an aggregate whose keys or arguments can raise keeps its whole input. Found by
    /// the second nightly run of this PR (int, signed, seed 48213634238); the aggregate cases by
    /// a plan-shape test of the fix.
    /// </summary>
    [Theory]
    [InlineData("SELECT a.k, a.x, c.x AS cx FROM a JOIN c ON a.k = c.k AND a.x + c.x > 3", false)]
    [InlineData("SELECT a.k, a.x, c.x AS cx FROM a JOIN c ON a.k = c.k AND a.x + c.x > 3", true)]
    [InlineData("SELECT a.k, a.x + c.x AS s FROM a JOIN c ON a.k = c.k", false)]
    [InlineData("SELECT a.k, a.x + c.x AS s FROM a JOIN c ON a.k = c.k", true)]
    [InlineData("SELECT a.k, SUM(a.x + c.x) AS s FROM a JOIN c ON a.k = c.k GROUP BY a.k", false)]
    [InlineData("SELECT a.k, SUM(a.x + c.x) AS s FROM a JOIN c ON a.k = c.k GROUP BY a.k", true)]
    [InlineData("SELECT a.k, SUM(a.x + 1) AS s FROM a GROUP BY a.k", false)]
    [InlineData("SELECT a.k, SUM(a.x + 1) AS s FROM a GROUP BY a.k", true)]
    public void SignedInputs_JoinPruning_KeepsTheWrittenPlansErrors(string sql, bool withAPresentRow)
    {
        // withAPresentRow: a's (0, 5, 0, 0) at +1 beside the cancelling pair, so an aggregate's group
        // has rows (the batch oracle evaluates it) and only narrowing hides the pair.
        IReadOnlyList<(object?[] Row, long Weight)> aRows =
            [(new object?[] { 0, int.MaxValue, -3L, 0 }, 1L), (new object?[] { 0, int.MaxValue, 1L, 0 }, -1L),
             .. withAPresentRow ? [(new object?[] { 0, 5, 0L, 0 }, 1L)] : Array.Empty<(object?[], long)>()];
        var program = new RandomProgram(TypeFamily.ByName("int"), 0, Signed: true, [new ProgramView("v1", sql, sql)],
            [[new Push("c", [(new object?[] { 0, 1 }, 1L)])], [new Push("a", aRows)]]);
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.StartsWith("OverflowException", o.AgreedError, StringComparison.Ordinal);
    }

    /// <summary>
    /// A view over a view with a filter the optimizer pushes below an outer join whose key raises: no engine
    /// evaluates the key of the filtered row, so none raises, and the oracle's optimized evaluation must agree.
    /// It optimized the outer plan only, not the CTE body the first view becomes, so it raised and the program
    /// was reported as diverging. Found by nightly edge-text programs (seeds 51361900698 and 51361899517,
    /// issue #142).
    /// </summary>
    [Theory]
    [InlineData(
        "edge-text",
        "SELECT a.k, a.x, b.x AS bx FROM a LEFT JOIN b ON a.k = b.k AND JSON_EXTRACT_STRING(a.x, '$.a') = b.x WHERE (SAFE_CAST(a.x AS DATE) IS NOT NULL)",
        "SELECT k, COUNT(*) AS n FROM ",
        " GROUP BY k",
        "a", "abc")]
    [InlineData(
        "edge-text-feldera",
        "SELECT a.k, a.x, b.x AS bx FROM a RIGHT JOIN b ON a.k = b.k AND CAST(a.x AS INT) = CAST(b.x AS INT) WHERE b.k IS NULL",
        "SELECT COUNT(*) AS k, COUNT(DISTINCT k) AS dk FROM ",
        "",
        "b", "123.456")]
    public void RaisingJoinKey_BelowAPushedFilter_InAViewOverAView_IsOrderDependent_NotADivergence(
        string family, string v1, string v2Head, string v2Tail, string table, string x)
    {
        object?[] row = table == "a" ? [2, x, 7L, 0] : [2, x, 1];
        var program = new RandomProgram(
            TypeFamily.ByName(family),
            0,
            false,
            [
                new ProgramView("v1", v1, v1),
                new ProgramView("v2", v2Head + "v1" + v2Tail, "WITH v1 AS (" + v1 + ") " + v2Head + "v1" + v2Tail),
            ],
            [[new Push(table, [(row, 1L)])]]);

        var outcome = ProgramOracle.Run(program, workers: 2);

        Assert.Null(outcome.Divergence);
        Assert.Null(outcome.AgreedError);
        Assert.Equal(1, outcome.OrderDependent); // the unoptimized plan does raise
    }
}
