// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.Sql;

/// <summary>
/// The three-argument <c>REGEXP_REPLACE</c> under each <see cref="SqlDialect"/> (decided 2026-12-10,
/// docs/design-robustness.md): <see cref="SqlDialect.Default"/> replaces the first match with
/// PostgreSQL's <c>\1</c> references, as DuckDB does; <see cref="SqlDialect.Feldera"/> replaces every
/// match with Rust's <c>$1</c> references, as Feldera's <c>regexp_replace3___</c> does. The
/// four-argument form is the same in both. The Rust expectations were taken from regex 1.12.3,
/// the crate Feldera's sqllib calls.
/// </summary>
public sealed class RegexpReplaceDialectTests
{
    private static readonly string[] Ddl = ["CREATE TABLE t (k INT, s VARCHAR)"];

    private static readonly (object?[] Row, long Weight)[] Rows =
    [
        ([1, Utf8String.Of("banana")], 1),
        ([2, Utf8String.Of("xyz")], 1),
        ([3, null], 1),
    ];

    /// <summary>Every compile of <paramref name="sql"/> under <paramref name="dialect"/> after one push: the
    /// serial program, the parallel program, the single query (and the typed query, if it compiled),
    /// and the batch oracle.</summary>
    private static Dictionary<string, SortedDictionary<string, long>> RunAll(
        string[] ddl, string sql, (string Table, (object?[] Row, long Weight)[] Rows)[] inputs, SqlDialect dialect)
    {
        var results = new Dictionary<string, SortedDictionary<string, long>>(StringComparer.Ordinal);
        string[] statements = [.. ddl, "CREATE VIEW v AS " + sql];
        var outputs = new HashSet<string> { "v" };

        var program = SqlProgram.Compile(statements, outputs, dialect: dialect);
        foreach (var (table, rows) in inputs)
        {
            program.Table(table).Push(rows);
        }

        program.Step();
        results["program"] = Cells.Canonical(program.Outputs["v"].CurrentView);

        Assert.True(SqlProgram.TryCompileParallel(statements, outputs, 2, out var parallel, dialect: dialect));
        using (parallel)
        {
            foreach (var (table, rows) in inputs)
            {
                parallel!.Table(table).Push(rows);
            }

            parallel!.Step();
            results["parallel program"] = Cells.Canonical(parallel.Outputs["v"].CurrentView);
        }

        LogicalPlan plan;
        var saved = SqlDialectMode.Dialect;
        SqlDialectMode.Dialect = dialect;
        try
        {
            plan = SingleQueryEngine.Resolve(ddl, sql);
        }
        finally
        {
            SqlDialectMode.Dialect = saved;
        }

        var query = PlanToCircuit.Compile(PlanOptimizer.Optimize(plan));
        foreach (var (table, rows) in inputs)
        {
            query.Table(table).Push(rows);
        }

        query.Step();
        results["query"] = Cells.Canonical(query.Current);

        if (TypedPlanCompiler.TryCompile(PlanOptimizer.Optimize(plan), out var typed))
        {
            foreach (var (table, rows) in inputs)
            {
                typed!.Table(table).Push(rows);
            }

            typed!.Step();
            results["typed"] = Cells.Canonical(typed.Current);
        }

        var tables = new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal);
        foreach (var (table, rows) in inputs)
        {
            var state = ZSet<StructuralRow, Z64>.Empty;
            foreach (var (row, w) in rows)
            {
                state += ZSet.Singleton(new StructuralRow(row), new Z64(w));
            }

            tables[table] = state;
        }

        results["batch"] = Cells.Canonical(BatchPlanEvaluator.Evaluate(
            plan, new BatchEvalContext(tables, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>())));
        return results;
    }

    private static void AllEqual(Dictionary<string, SortedDictionary<string, long>> results, params string[] expected)
    {
        var want = string.Join(" ", expected);
        foreach (var (engine, got) in results)
        {
            Assert.True(want == string.Join(" ", got.Select(kv => $"{kv.Key}x{kv.Value}")),
                $"{engine}: expected {want}, got {string.Join(" ", got.Select(kv => $"{kv.Key}x{kv.Value}"))}");
        }
    }

    private static Dictionary<string, SortedDictionary<string, long>> RunOne(string sql, SqlDialect dialect) =>
        RunAll(Ddl, sql, [("t", Rows)], dialect);

    [Fact]
    public void Default_ReplacesTheFirstMatch_OnEveryPath()
    {
        var results = RunOne("SELECT k, REGEXP_REPLACE(s, 'a', 'Q') AS e FROM t", SqlDialect.Default);
        Assert.Contains("batch", results.Keys);
        AllEqual(results, "(n1, s'bQnana')x1", "(n2, s'xyz')x1", "(n3, ∅)x1");
    }

    [Fact]
    public void Feldera_ReplacesEveryMatch_OnEveryPath()
    {
        var results = RunOne("SELECT k, REGEXP_REPLACE(s, 'a', 'Q') AS e FROM t", SqlDialect.Feldera);
        AllEqual(results, "(n1, s'bQnQnQ')x1", "(n2, s'xyz')x1", "(n3, ∅)x1");
    }

    [Fact]
    public void Default_ReadsBackslashReferences_DollarIsLiteral()
    {
        var results = RunOne(@"SELECT k, REGEXP_REPLACE(s, '(a)(n)', '\2\1$1') AS e FROM t", SqlDialect.Default);
        AllEqual(results, "(n1, s'bna$1ana')x1", "(n2, s'xyz')x1", "(n3, ∅)x1");
    }

    [Fact]
    public void Feldera_ReadsDollarReferences_BackslashIsLiteral()
    {
        var results = RunOne(@"SELECT k, REGEXP_REPLACE(s, '(a)(n)', '${2}$1\1') AS e FROM t", SqlDialect.Feldera);
        AllEqual(results, @"(n1, s'bna\1na\1a')x1", "(n2, s'xyz')x1", "(n3, ∅)x1");
    }

    /// <summary>The four-argument form is PostgreSQL's in both dialects: first match without <c>g</c>,
    /// <c>\1</c> references.</summary>
    [Theory]
    [InlineData(SqlDialect.Default)]
    [InlineData(SqlDialect.Feldera)]
    public void FourArgumentForm_IsTheSame_InBothDialects(SqlDialect dialect)
    {
        AllEqual(RunOne(@"SELECT k, REGEXP_REPLACE(s, '(a)', '<\1>', 'i') AS e FROM t", dialect),
            "(n1, s'b<a>nana')x1", "(n2, s'xyz')x1", "(n3, ∅)x1");
        AllEqual(RunOne(@"SELECT k, REGEXP_REPLACE(s, '(a)', '<\1>', 'g') AS e FROM t", dialect),
            "(n1, s'b<a>n<a>n<a>')x1", "(n2, s'xyz')x1", "(n3, ∅)x1");
    }

    /// <summary>The Feldera stamp survives the optimizer's column remapping: join column pruning narrows
    /// both inputs, so the call over <c>b.s</c> is rebuilt with new column indices.</summary>
    [Fact]
    public void Feldera_SurvivesColumnRemapping_ThroughAJoin()
    {
        string[] ddl = ["CREATE TABLE a (k INT, pad1 INT, pad2 INT)", "CREATE TABLE b (pad INT, k INT, s VARCHAR)"];
        (object?[] Row, long Weight)[] aRows = [([1, 7, 8], 1), ([2, 7, 8], 1)];
        (object?[] Row, long Weight)[] bRows = [([0, 1, Utf8String.Of("banana")], 1), ([0, 2, Utf8String.Of("aa")], 1)];
        const string Sql = "SELECT a.k, REGEXP_REPLACE(b.s, 'a', 'Q') AS e FROM a JOIN b ON a.k = b.k";
        AllEqual(RunAll(ddl, Sql, [("a", aRows), ("b", bRows)], SqlDialect.Feldera),
            "(n1, s'bQnQnQ')x1", "(n2, s'QQ')x1");
        AllEqual(RunAll(ddl, Sql, [("a", aRows), ("b", bRows)], SqlDialect.Default),
            "(n1, s'bQnana')x1", "(n2, s'Qa')x1");
    }

    /// <summary>The stamp survives filter pushdown: to a join's right input, which shifts the call's
    /// column indices, and past a projection, which substitutes the projected call for its alias.</summary>
    [Theory]
    [InlineData(SqlDialect.Feldera, "(n1, s'banana')x1")]
    [InlineData(SqlDialect.Default)]
    public void SurvivesFilterPushdown_ToAJoinInput(SqlDialect dialect, params string[] expected)
    {
        string[] ddl = ["CREATE TABLE a (k INT, pad1 INT, pad2 INT)", "CREATE TABLE b (pad INT, k INT, s VARCHAR)"];
        (object?[] Row, long Weight)[] aRows = [([1, 7, 8], 1), ([2, 7, 8], 1)];
        (object?[] Row, long Weight)[] bRows = [([0, 1, Utf8String.Of("banana")], 1), ([0, 2, Utf8String.Of("aa")], 1)];
        AllEqual(RunAll(ddl, "SELECT a.k, b.s FROM a JOIN b ON a.k = b.k WHERE REGEXP_REPLACE(b.s, 'a', 'Q') = 'bQnQnQ'",
            [("a", aRows), ("b", bRows)], dialect), expected);
    }

    [Theory]
    [InlineData(SqlDialect.Feldera, "(n2)x1")]
    [InlineData(SqlDialect.Default)]
    public void SurvivesFilterPushdown_PastAProjection(SqlDialect dialect, params string[] expected)
    {
        // The call sits in the predicate, over a projected column, so substitution rebuilds it.
        AllEqual(RunOne("SELECT k2 FROM (SELECT k + 1 AS k2, s || '' AS e FROM t) AS x WHERE REGEXP_REPLACE(e, 'a', 'Q') = 'bQnQnQ'", dialect),
            expected);
    }

    // ---------- The Default (PostgreSQL) runtime and surrogate pairs ----------

    /// <summary>.NET searches UTF-16 code units, so an empty match can fall between the halves of a
    /// surrogate pair; PostgreSQL matches characters and never does. Such a match is skipped, and does
    /// not use up the first-match replacement.</summary>
    [Theory]
    [InlineData("a😀b", @"\B", null, "a😀b")]
    [InlineData("a😀b", @"\B", "g", "a😀b")]
    [InlineData("a😀b", "", null, "-a😀b")]
    [InlineData("a😀b", "", "g", "-a-😀-b-")]
    [InlineData("a😀b", @"\B|b", null, "a😀-")]
    [InlineData("a😀b", "x*", "g", "-a-😀-b-")]
    [InlineData("😀😀", "x*", "g", "-😀-😀-")]
    public void Default_Runtime_NoEmptyMatchInsideASurrogatePair(string value, string pattern, string? flags, string expected)
    {
        var got = flags is null
            ? SqlBuiltinRuntime.RegexpReplace(Utf8String.Of(value), Utf8String.Of(pattern), Utf8String.Of("-"))
            : SqlBuiltinRuntime.RegexpReplaceFlags(
                Utf8String.Of(value), Utf8String.Of(pattern), Utf8String.Of("-"), Utf8String.Of(flags));
        Assert.Equal(expected, ((Utf8String)got!).ToStringDecoded());
    }

    // ---------- Feldera's runtime, against Rust's regex 1.12.3 ----------

    [Theory]
    [InlineData("baaac", "a*", "-", "-b-c-")]          // no empty match where the previous one ended
    [InlineData("abc", "x*", "-", "-a-b-c-")]
    [InlineData("aa", "", "-", "-a-a-")]
    [InlineData("😀b", "x*", "-", "-😀-b-")]           // steps over a surrogate pair whole
    [InlineData("a😀b", @"\B", "-", "a😀b")]            // no empty match inside a surrogate pair
    [InlineData("a😀b", "", "-", "-a-😀-b-")]
    [InlineData("aaa", "a", "b", "bbb")]
    [InlineData("xyz", "a", "b", "xyz")]
    [InlineData("aXa", "a", "[$0]", "[a]X[a]")]
    [InlineData("ab", "(a)", "$1x|${1}x|$$|\\1|$9|$x", "|ax|$|\\1||b")] // longest name; missing group empty
    [InlineData("ab", "a", "x$", "x$b")]                // a trailing $ is literal
    [InlineData("ab", "a", "${1", "${1b")]              // an unclosed brace is literal
    [InlineData("ab", "(a)", "${+1}", "ab")]            // usize::from_str takes a leading '+'
    [InlineData("ab", "(a)", "$+1", "$+1b")]            // ... but only inside braces
    [InlineData("ab", "(a)", "$01", "ab")]
    [InlineData("ab", "(a)", "$1_", "b")]
    [InlineData("ab", "(a)", "${}", "b")]
    [InlineData("ab", "(a)", "${99999999999999999999999}", "b")]
    [InlineData("abab", "(a)|(z)", "[$2]", "[]b[]b")]   // a group that took no part is empty
    [InlineData("deep fried", @"(?<first>\w+)\s+(?<second>\w+)", "${first}_$second", "deep_fried")]
    [InlineData("Springsteen, Bruce", @"(?<last>[^,\s]+),\s+(?<first>\S+)", "$first $last", "Bruce Springsteen")]
    [InlineData("Springsteen, Bruce", @"([^,\s]+),\s+(\S+)", "$2 $1", "Bruce Springsteen")]
    public void Feldera_Runtime_MatchesRustReplaceAll(string value, string pattern, string replacement, string expected)
    {
        var got = SqlBuiltinRuntime.RegexpReplaceFeldera(
            Utf8String.Of(value), Utf8String.Of(pattern), Utf8String.Of(replacement));
        Assert.Equal(expected, ((Utf8String)got!).ToStringDecoded());
    }

    [Fact]
    public void Feldera_Runtime_NullOperand_IsNull()
    {
        var a = Utf8String.Of("a");
        Assert.Null(SqlBuiltinRuntime.RegexpReplaceFeldera(null, a, a));
        Assert.Null(SqlBuiltinRuntime.RegexpReplaceFeldera(a, null, a));
        Assert.Null(SqlBuiltinRuntime.RegexpReplaceFeldera(a, a, null));
    }
}
