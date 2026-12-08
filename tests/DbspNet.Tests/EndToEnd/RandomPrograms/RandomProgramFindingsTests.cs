// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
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
    /// now renders equal values equally (-0.0 as 0): CAST, and the cast fused into CONCAT_WS / MD5. Found by double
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
        AllEqual(RunAll(ddl, sql, "a", [([1, -0.0], 1), ([1, 0.0], 1)]), "(n1, s'0')x2");

        // Two ticks, -0.0 first: each tick's delta is rendered on its own.
        var program = SqlProgram.Compile([.. ddl, "CREATE VIEW v AS " + sql], new HashSet<string> { "v" });
        program.Table("a").Push([([1, -0.0], 1L)]);
        program.Step();
        program.Table("a").Push([([1, 0.0], 1L)]);
        program.Step();
        Assert.Equal("(n1, s'0')x2", string.Join(" ", Cells.Canonical(program.Outputs["v"].CurrentView).Select(kv => $"{kv.Key}x{kv.Value}")));
    }

    /// <summary>
    /// Under DBSPNET_SIGNED_INPUTS the exact COUNT(DISTINCT), MIN, MAX and NULLable SUM test whether
    /// some row carrying a value has positive (non-zero) weight. Pruning a join input below such an
    /// aggregate merged two join rows that differ only in a pruned column, at +1 and -1, so the value
    /// vanished: the optimized program disagreed with the batch oracle over the unoptimized plan.
    /// Found by signed double and decimal programs (seeds 157, 1142) for COUNT(DISTINCT) and an int
    /// program (seed 502545) for SUM.
    /// </summary>
    [Theory]
    [InlineData("SELECT a.k, COUNT(DISTINCT b.w) AS dw FROM a JOIN b ON a.x = b.x GROUP BY a.k", "(n2, n2)x1")]
    [InlineData("SELECT a.k, SUM(a.y) AS s, COUNT(*) AS c FROM a JOIN b ON a.x = b.x GROUP BY a.k", "(n2, n0, n1)x1")]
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
}
