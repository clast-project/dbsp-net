// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Linq.Expressions;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;
using DbspNet.Sql.Parser;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.EndToEnd.SqlLogicTest;

/// <summary>
/// Regression tests for the engine bugs and gaps the sqllogictest gate found (docs/design-robustness.md,
/// Phase 1, sqllogictest). Each names the corpus query that found it, and fails with its fix undone.
/// </summary>
public sealed class SltFindingsTests
{
    /// <summary>Run an SLT script on the incremental harness (serial program, incremental ≡ batch after
    /// every tick); every query must pass.</summary>
    private static void Slt(string script)
    {
        var result = SltRunner.Run(SltFile.Parse("finding.test", script));
        Assert.Empty(result.Statements.Select(s => s.Detail));
        Assert.All(result.Queries, q => Assert.True(q.Status == SltStatus.Pass, $"line {q.Line}: {q.Detail}"));
        Assert.NotEmpty(result.Queries);
    }

    /// <summary>Every compile of <paramref name="sql"/> over <paramref name="ddl"/> after one push: the serial
    /// program, the single query, the typed query (when it compiles), and the batch evaluator.</summary>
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
            Assert.True(want == string.Join(" ", got.Select(kv => $"{kv.Key}x{kv.Value}")),
                $"{engine}: {string.Join(" ", got.Select(kv => $"{kv.Key}x{kv.Value}"))}");
        }
    }

    /// <summary>
    /// FLOAT did not parse as a type, so every index/* file failed at its first CREATE TABLE
    /// (<c>tab0(pk INTEGER PRIMARY KEY, col0 INTEGER, col1 FLOAT, …)</c>). FLOAT is DOUBLE PRECISION, as in
    /// PostgreSQL and Calcite. It stays a contextual word: a column may still be named float.
    /// </summary>
    [Fact]
    public void Float_IsDoublePrecision()
    {
        var resolved = SqlProgram.Resolve(
            ["CREATE TABLE t (k INTEGER, f FLOAT)", "CREATE VIEW v AS SELECT k, f * 2 AS g, CAST(k AS FLOAT) AS h FROM t"],
            new HashSet<string> { "v" });
        Assert.IsType<SqlDoubleType>(resolved.Tables[0].Schema[1].Type);
        Assert.IsType<SqlDoubleType>(resolved.Views[0].Query.Schema[2].Type);

        var results = RunAll(["CREATE TABLE t (k INTEGER, f FLOAT)"], "SELECT k, f * 2 AS g, CAST(k AS FLOAT) AS h FROM t", "t",
            [([1, 2.5], 1)]);
        AllEqual(results, "(n1, d5, d1)x1");

        SqlProgram.Resolve(["CREATE TABLE u (float INTEGER)", "CREATE VIEW w AS SELECT float + 1 AS x FROM u"], new HashSet<string> { "w" });
    }

    /// <summary>
    /// <c>COUNT ( ALL - 55 )</c> (random/expr) did not parse. ALL is the default quantifier of an aggregate;
    /// on a scalar function it is an error, as in Calcite and PostgreSQL.
    /// </summary>
    [Fact]
    public void AllQuantifier_IsTheAggregateDefault()
    {
        var results = RunAll(["CREATE TABLE t (k INTEGER, x INTEGER)"],
            "SELECT k, COUNT(ALL x) AS c, SUM(ALL x) AS s FROM t GROUP BY k", "t",
            [([1, 5], 1), ([1, 5], 1), ([1, null], 1)]);
        AllEqual(results, "(n1, n2, n10)x1");

        var ex = Assert.Throws<ResolveException>(() => SingleQueryEngine.Resolve(["CREATE TABLE t (x INTEGER)"], "SELECT ABS(ALL x) FROM t"));
        Assert.Contains("ALL applies only to an aggregate", ex.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// <c>MIN ( DISTINCT … )</c> and <c>MAX ( DISTINCT … )</c> (random/aggregates) were refused. The extremes of
    /// the distinct values are the extremes of all of them.
    /// </summary>
    [Fact]
    public void MinMaxDistinct_AreMinMax()
    {
        var results = RunAll(["CREATE TABLE t (k INTEGER, x INTEGER)"],
            "SELECT k, MIN(DISTINCT x) AS lo, MAX(DISTINCT x) AS hi FROM t GROUP BY k", "t",
            [([1, 5], 2), ([1, 3], 1), ([1, null], 1), ([2, 7], 1)]);
        AllEqual(results, "(n1, n3, n5)x1 (n2, n7, n7)x1");

        Assert.Throws<ResolveException>(() => SingleQueryEngine.Resolve(["CREATE TABLE t (x INTEGER)"], "SELECT SUM(DISTINCT x) FROM t"));
    }

    /// <summary>
    /// <c>NULLIF ( - 37, COUNT ( * ) )</c> (random/expr/slt_good_0.test:699) failed the step on every path with
    /// "Unable to cast object of type 'System.Int64' to type 'System.Int32'": the call compared, and returned,
    /// its first argument cast to the common type (BIGINT), but was declared as the first argument's type
    /// (INTEGER). NULLIF(a, b) is CASE WHEN a = b THEN NULL ELSE a END, of a's type (Calcite's).
    /// </summary>
    [Fact]
    public void NullIf_OfMixedIntegerTypes_HasTheFirstArgumentsType()
    {
        var resolved = SqlProgram.Resolve(
            ["CREATE TABLE t (k INTEGER, b BIGINT)", "CREATE VIEW v AS SELECT NULLIF(k, b) AS n FROM t"], new HashSet<string> { "v" });
        Assert.IsType<SqlIntegerType>(resolved.Views[0].Query.Schema[0].Type);

        var results = RunAll(["CREATE TABLE t (k INTEGER, b BIGINT)"], "SELECT k, NULLIF(k, b) AS n FROM t", "t",
            [([1, 1L], 1), ([2, 3L], 1), ([3, null], 1)]);
        AllEqual(results, "(n1, ∅)x1", "(n2, n2)x1", "(n3, n3)x1");

        Slt("""
            query I nosort
            SELECT NULLIF ( - 37, COUNT ( * ) ) AS col0
            ----
            -37
            """);
    }

    /// <summary>
    /// Review of #29: NULLIF compared and returned its first argument in the common type, cast back. A
    /// BIGINT beside a DOUBLE does not survive that: 2^63 − 1 rounds to 2^63 and the cast back overflows,
    /// and 2^53 + 1 comes back as 2^53. The comparison is in the common type; the value returned is the
    /// argument as written. And an untyped NULL first argument was cast back to the NULL type, which does
    /// not compile.
    /// </summary>
    [Fact]
    public void NullIf_ReturnsItsFirstArgument_AsWritten()
    {
        var results = RunAll(["CREATE TABLE t (k BIGINT, d DOUBLE)"], "SELECT k, NULLIF(k, d) AS n FROM t", "t",
            [([9223372036854775807L, 0.0], 1), ([9007199254740993L, 1.0], 1), ([5L, 5.0], 1)]);
        Assert.Contains("typed", results.Keys);
        AllEqual(results, "(n5, ∅)x1", "(n9007199254740993, n9007199254740993)x1", "(n9223372036854775807, n9223372036854775807)x1");

        var nulls = RunAll(["CREATE TABLE t (a INTEGER)"], "SELECT a, NULLIF(NULL, a) IS NULL AS n FROM t", "t", [([1], 1)]);
        AllEqual(nulls, "(n1, true)x1");

        // Of the common type, as in PostgreSQL (pg_typeof(NULLIF(NULL, 1)) is integer).
        var typed = SqlProgram.Resolve(
            ["CREATE TABLE t (a INTEGER)", "CREATE VIEW v AS SELECT NULLIF(NULL, a) AS n FROM t"], new HashSet<string> { "v" });
        Assert.IsType<SqlIntegerType>(typed.Views[0].Query.Schema[0].Type);
    }

    /// <summary>
    /// Review of #29: ROUND of an integer has nothing to round, but its scale is still an argument SQL
    /// evaluates. Once the structural compiler bound every operand, it raised for <c>ROUND(i, 1 / z)</c> at
    /// z = 0 while the typed compiler, which returned i alone, did not.
    /// </summary>
    [Fact]
    public void Round_OfAnInteger_EvaluatesItsScale_OnBothPaths()
    {
        const string Sql = "SELECT ROUND(i, 1 / z) AS r FROM t";
        string[] ddl = ["CREATE TABLE t (i INTEGER, z INTEGER)"];
        (object?[] Row, long Weight)[] rows = [([7, 0], 1)];

        var program = SqlProgram.Compile([.. ddl, "CREATE VIEW v AS " + Sql], new HashSet<string> { "v" });
        program.Table("t").Push(rows);
        Assert.ThrowsAny<ArithmeticException>(() => program.Step());

        var plan = PlanOptimizer.Optimize(SingleQueryEngine.Resolve(ddl, Sql));
        Assert.True(TypedPlanCompiler.TryCompile(plan, out var typed));
        typed!.Table("t").Push(rows);
        Assert.ThrowsAny<ArithmeticException>(() => typed.Step());
    }

    /// <summary>
    /// <c>WHERE NULL &lt;&gt; NULL</c> and <c>WHERE NULL BETWEEN NULL AND …</c> (random/aggregates/slt_good_0.test:684,
    /// 1568) failed the step with "no CLR mapping for NULL": with two untyped NULLs no operand types the
    /// comparison. As PostgreSQL resolves unknown against unknown, they compare as text; the result is NULL.
    /// </summary>
    [Fact]
    public void NullAgainstNull_IsNull()
    {
        var results = RunAll(["CREATE TABLE t (k INTEGER)"],
            "SELECT k, (NULL = NULL) IS NULL AS a FROM t WHERE NOT (NULL <> NULL) IS NOT NULL", "t", [([1], 1)]);
        AllEqual(results, "(n1, true)x1");

        Slt("""
            statement ok
            CREATE TABLE tab2(col0 INTEGER, col1 INTEGER)

            statement ok
            INSERT INTO tab2 VALUES(64,77)

            query I rowsort
            SELECT col1 FROM tab2 WHERE NULL <> NULL
            ----

            query I rowsort
            SELECT col1 FROM tab2 WHERE NULL BETWEEN NULL AND CAST ( 90 AS REAL )
            ----

            query I rowsort
            SELECT col1 FROM tab2 WHERE ( NULL = NULL ) IS NULL
            ----
            77
            """);
    }

    /// <summary>
    /// random/expr/slt_good_0.test:8234 crashed the process with a stack overflow in the compiled lambda.
    /// The structural compiler put an operand into the tree twice wherever it tested it for NULL and then
    /// used its value (arithmetic, comparison, unary minus, CAST, NULLIF, COALESCE, ROUND, POWER, LOG and the
    /// NULL-propagating unary functions), so nesting doubled the code, and the evaluation, at every level.
    /// Each such operand is now bound to a local once (<c>ExpressionCompiler.Once</c>).
    /// </summary>
    [Fact]
    public void DeeplyNestedArithmetic_DoesNotOverflowTheStack()
    {
        Slt("""
            query I rowsort label-898
            SELECT + ( - 12 ) * - 3 + - CASE 43 WHEN - 40 + NULLIF ( + NULLIF ( + 48, - 84 ), - CASE 35 WHEN + COALESCE ( 51, 55 + - + CAST ( NULL AS INTEGER ) * + 5, 79 ) + + NULLIF ( - 63, 3 + + + ( 51 ) ) * ( 94 ) * + 9 + ( - 98 ) THEN + 91 ELSE - 27 + 62 * + 9 END ) THEN + 61 * + + 7 END + + + ( + - 82 ) * + 24
            ----
            NULL
            """);
    }

    /// <summary>
    /// <c>SELECT col1 * cor0.col1 * 56 AS col1 FROM tab2 AS cor0 GROUP BY cor0.col1</c>
    /// (random/groupby/slt_good_0.test:60) was refused: "column 'col1' must appear in GROUP BY". The key
    /// was matched by its spelling, and col1 and cor0.col1 name one column. They are one key, as in
    /// PostgreSQL.
    /// </summary>
    [Fact]
    public void GroupByKey_MatchesTheColumnUnderAnyName()
    {
        var r2 = RunAll(["CREATE TABLE tab2 (col0 INTEGER, col1 INTEGER)"],
            "SELECT col1 * cor0.col1 * 56 AS a FROM tab2 AS cor0 GROUP BY cor0.col1", "tab2",
            [([1, 2], 1), ([3, 2], 1), ([4, 5], 1)]);
        AllEqual(r2, "(n1400)x1", "(n224)x1");

        var r3 = RunAll(["CREATE TABLE tab2 (col0 INTEGER, col1 INTEGER)"],
            "SELECT tab2.col1 / tab2.col1 AS a, COUNT(*) AS n FROM tab2 GROUP BY col1", "tab2",
            [([1, 2], 1), ([3, 2], 1), ([4, 5], 1)]);
        AllEqual(r3, "(n1, n1)x1", "(n1, n2)x1");
    }

    /// <summary>
    /// <c>GROUP BY col2, col2</c> and <c>GROUP BY col0, cor0.col1, cor0.col1</c> (random/groupby/slt_good_0.test:490,
    /// 317) were refused as a "duplicate GROUP BY key". A repeated key groups nothing more, as in PostgreSQL.
    /// </summary>
    [Fact]
    public void GroupBy_RepeatedKey_GroupsAsOnce()
    {
        var results = RunAll(["CREATE TABLE t (a INTEGER, b INTEGER)"],
            "SELECT a, COUNT(*) AS n FROM t AS c GROUP BY a, c.a, a", "t",
            [([1, 10], 1), ([1, 20], 1), ([2, 30], 1)]);
        AllEqual(results, "(n1, n2)x1", "(n2, n1)x1");

        var r2 = RunAll(["CREATE TABLE t (a INTEGER, b INTEGER)"],
            "SELECT b, a, COUNT(*) AS n FROM t GROUP BY a, b, b", "t",
            [([1, 10], 2), ([2, 10], 1)]);
        AllEqual(r2, "(n10, n1, n2)x1", "(n10, n2, n1)x1");
    }

    /// <summary>
    /// <c>SELECT * FROM tab0 AS cor0 GROUP BY cor0.col1, cor0.col2, cor0.col0</c>
    /// (random/groupby/slt_good_0.test:116) was refused: the star was not allowed with GROUP BY. It names
    /// every column, and every column is a key, so it is allowed, as in PostgreSQL; a column that is not a
    /// key is still refused.
    /// </summary>
    [Fact]
    public void GroupBy_StarOverGroupedColumns_IsAllowed()
    {
        var results = RunAll(["CREATE TABLE tab0 (col0 INTEGER, col1 INTEGER, col2 INTEGER)"],
            "SELECT * FROM tab0 AS cor0 GROUP BY cor0.col1, cor0.col2, cor0.col0", "tab0",
            [([1, 2, 3], 2), ([4, 5, 6], 1)]);
        AllEqual(results, "(n1, n2, n3)x1", "(n4, n5, n6)x1");

        var ex = Assert.Throws<ResolveException>(() => SingleQueryEngine.Resolve(
            ["CREATE TABLE tab0 (col0 INTEGER, col1 INTEGER, col2 INTEGER)"], "SELECT * FROM tab0 GROUP BY col0, col1"));
        Assert.Contains("must appear in GROUP BY", ex.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// <c>FROM ( tab0 AS cor0 CROSS JOIN tab0 cor1 )</c> (random/aggregates/slt_good_0.test:81) did not parse:
    /// a parenthesis in FROM was always read as a derived table. A table name after it makes it a
    /// parenthesized join.
    /// </summary>
    [Fact]
    public void ParenthesizedJoin_InFrom_Parses()
    {
        var results = RunAll(["CREATE TABLE t (a INTEGER)"],
            "SELECT x.a AS l, y.a AS r FROM ( t AS x CROSS JOIN t y ) WHERE x.a < y.a", "t",
            [([1], 1), ([2], 1)]);
        AllEqual(results, "(n1, n2)x1");

        var r2 = RunAll(["CREATE TABLE t (a INTEGER)"],
            "SELECT COUNT(*) AS n FROM (t AS x JOIN t AS y ON x.a = y.a) JOIN t AS z ON z.a = x.a", "t",
            [([1], 1), ([2], 1)]);
        AllEqual(r2, "(n2)x1");
    }

    /// <summary>
    /// <c>SELECT + 1 / CASE + + 26 WHEN - 12 * + 96 THEN + - 18 * + COUNT ( * ) + + 15 END</c>
    /// (random/expr/slt_good_0.test:1553) was refused: "aggregate function 'count' is not allowed here". A
    /// query whose only aggregates sit inside a CASE was not seen as an aggregate query, and an aggregate
    /// query could not hold a CASE at all ("unsupported expression in aggregate query: CaseExpression",
    /// random/expr/slt_good_0.test:92).
    /// </summary>
    [Fact]
    public void Case_OverAggregates_IsAnAggregateQuery()
    {
        Slt("""
            statement ok
            CREATE TABLE t(a INTEGER, b INTEGER)

            statement ok
            INSERT INTO t VALUES(1,10),(2,20),(3,NULL)

            query I nosort
            SELECT CASE WHEN COUNT(*) > 2 THEN MAX(a) ELSE MIN(a) END FROM t
            ----
            3

            query I nosort
            SELECT COUNT(*) + CASE SUM(b) WHEN 30 THEN 100 ELSE 0 END FROM t
            ----
            103

            query II rowsort
            SELECT a, CASE WHEN a > 1 THEN COUNT(*) ELSE MAX(b) END FROM t GROUP BY a
            ----
            1
            10
            2
            1
            3
            1

            query I nosort
            SELECT + 1 / CASE + + 26 WHEN - 12 * + 96 THEN + - 18 * + COUNT ( * ) + + 15 END AS col1
            ----
            NULL
            """);
    }

    /// <summary>
    /// <c>WHERE … OR (col1 IN (SELECT col4 FROM tab0 WHERE …)) …</c> (index/between/10/slt_good_0.test:352, and
    /// most of index/in and index/view) was refused: an IN (subquery) was taken only as a top-level conjunct
    /// of WHERE. Below the top-level AND it is a per-row boolean, lifted as SELECT's are, with SQL's
    /// three-valued result.
    /// </summary>
    [Fact]
    public void InSubquery_BelowTheTopLevelAnd_IsAPerRowBoolean()
    {
        Slt("""
            statement ok
            CREATE TABLE t(k INTEGER, a INTEGER)

            statement ok
            CREATE TABLE u(b INTEGER)

            statement ok
            INSERT INTO t VALUES(1,1),(2,2),(3,NULL),(4,9)

            statement ok
            INSERT INTO u VALUES(1),(NULL)

            query I rowsort
            SELECT k FROM t WHERE a > 5 OR a IN (SELECT b FROM u)
            ----
            1
            4

            query I rowsort
            SELECT k FROM t WHERE NOT (a IN (SELECT b FROM u)) OR k = 3
            ----
            3

            query I rowsort
            SELECT k FROM t WHERE a NOT IN (SELECT b FROM u WHERE b IS NOT NULL) OR a IS NULL
            ----
            2
            3
            4

            query I rowsort
            SELECT k FROM t WHERE (a IN (SELECT b FROM u) AND k < 3) OR k = 4
            ----
            1
            4

            query II rowsort
            SELECT * FROM t WHERE a > 5 OR a IN (SELECT b FROM u)
            ----
            1
            1
            4
            9

            query I nosort
            SELECT COUNT(*) FROM (SELECT DISTINCT * FROM t WHERE NOT (a IN (SELECT b FROM u)) OR k = 3) AS d
            ----
            1
            """);
    }

    /// <summary>
    /// <c>CASE WHEN - ( - 61 ) IN ( MIN ( ALL + 85 ) / … ) THEN + 12 END</c> (random/expr/slt_good_52.test:8744)
    /// was refused: "unsupported expression in aggregate query: InListExpression". An IN list over a
    /// group's aggregates resolves as one over a row does.
    /// </summary>
    [Fact]
    public void InList_OverAggregates_Resolves()
    {
        Slt("""
            statement ok
            CREATE TABLE t(g INTEGER, a INTEGER)

            statement ok
            INSERT INTO t VALUES(1,5),(1,6),(2,7)

            query II rowsort
            SELECT g, COUNT(*) IN (2, 3) FROM t GROUP BY g
            ----
            1
            1
            2
            0

            query I nosort
            SELECT CASE WHEN 61 IN ( MIN ( ALL + 85 ) / 1, MAX ( a ) ) THEN 12 ELSE 0 END FROM t
            ----
            0
            """);
    }

    /// <summary>
    /// <c>SELECT CASE WHEN NULL BETWEEN ( MIN ( + 80 ) ) AND NULL THEN … END</c> (random/expr/slt_good_57.test:29440)
    /// failed the step with "no CLR mapping for NULL": the NULL-against-NULL rule
    /// (<see cref="NullAgainstNull_IsNull"/>) covered comparisons over a row, not over a group's aggregates.
    /// </summary>
    [Fact]
    public void NullAgainstNull_OverAggregates_IsNull()
    {
        Slt("""
            query I nosort
            SELECT CASE WHEN NULL BETWEEN ( MIN ( + 80 ) ) AND NULL THEN + 66 - + 56 ELSE + 98 END AS col1
            ----
            98

            query I nosort
            SELECT CASE WHEN NOT NULL < NULL THEN 49 ELSE COUNT(*) END
            ----
            1
            """);
    }

    /// <summary>A row type the typed compiler reads columns from (fields F0…F5).</summary>
    public sealed class Row
    {
#pragma warning disable SA1401, CA1051 // The typed compiler reads public fields by name.
        public int? F0;
        public double? F1;
        public Utf8String? F2;
        public Clast.DatabaseDecimal.Values.Decimal128? F3;
        public bool? F4;
        public Timestamp? F5;
#pragma warning restore SA1401, CA1051
    }

    private const string RowDdl = "CREATE TABLE t (i INTEGER, d DOUBLE, s VARCHAR, n DECIMAL(10,2), b BOOLEAN, ts TIMESTAMP)";

    /// <summary>
    /// Each template reads <c>{x}</c> once. Nested <c>depth</c> times, its compiled tree must grow linearly:
    /// the size at depth 12 is at most three times the size at depth 6 (a duplicated operand makes it 64 times).
    /// </summary>
    [Theory]
    [InlineData("{x} + 1", "i")]
    [InlineData("{x} - i", "i")]
    [InlineData("{x} * 2", "i")]
    [InlineData("{x} / 2", "i")]
    [InlineData("{x} % 7", "i")]
    [InlineData("- {x}", "i")]
    [InlineData("CAST({x} AS BIGINT)", "i")]
    [InlineData("NULLIF({x}, 3)", "i")]
    [InlineData("COALESCE({x}, 1)", "i")]
    [InlineData("COALESCE(i, {x})", "i")]
    [InlineData("ABS({x})", "i")]
    [InlineData("CASE WHEN i > 0 THEN {x} ELSE 0 END", "i")]
    [InlineData("{x} + 0.5", "d")]
    [InlineData("ROUND({x}, 1)", "d")]
    [InlineData("POWER({x}, 1)", "d")]
    [InlineData("SQRT({x})", "d")]
    [InlineData("LOG(2, {x})", "d")]
    [InlineData("GREATEST({x}, d)", "d")]
    [InlineData("{x} * 1.5", "n")]
    [InlineData("ROUND({x}, 1)", "n")]
    [InlineData("UPPER({x})", "s")]
    [InlineData("{x} || 'a'", "s")]
    [InlineData("TRIM({x})", "s")]
    [InlineData("SUBSTRING({x}, 1, 3)", "s")]
    [InlineData("NOT {x}", "b")]
    [InlineData("({x}) AND b", "b")]
    [InlineData("({x}) = b", "b")]
    [InlineData("{x} + INTERVAL '1' DAY", "ts")]
    public void NestedOperators_CompileToATreeLinearInDepth(string template, string leaf)
    {
        var shallow = Sizes(template, leaf, 6);
        var deep = Sizes(template, leaf, 12);
        Assert.True(deep.Structural <= 3 * shallow.Structural,
            $"structural: {shallow.Structural} nodes at depth 6, {deep.Structural} at depth 12");
        if (shallow.Typed is { } ts && deep.Typed is { } td)
        {
            Assert.True(td <= 3 * ts, $"typed: {ts} nodes at depth 6, {td} at depth 12");
        }
    }

    private static (long Structural, long? Typed) Sizes(string template, string leaf, int depth)
    {
        var expr = leaf;
        for (var i = 0; i < depth; i++)
        {
            expr = template.Replace("{x}", "(" + expr + ")", StringComparison.Ordinal);
        }

        var resolved = SqlProgram.Resolve([RowDdl, $"CREATE VIEW v AS SELECT {expr} AS c FROM t"], new HashSet<string> { "v" });
        var projection = Projection(resolved.Views[0].Query);
        var structural = Count(ExpressionCompiler.BuildLambda(projection));
        var row = System.Linq.Expressions.Expression.Parameter(typeof(Row), "row");
        long? typed = TypedExpressionCompiler.TryBuildInto(projection, row) is { } t ? Count(t) : null;
        return (structural, typed);
    }

    private static ResolvedExpression Projection(LogicalPlan plan) => plan switch
    {
        ProjectPlan p => p.Projections[0].Expression,
        _ => throw new InvalidOperationException("expected a projection, got " + plan.GetType().Name),
    };

    /// <summary>The tree's size as it is emitted: every reference to a shared node counts again.</summary>
    private static long Count(System.Linq.Expressions.Expression e)
    {
        var counter = new NodeCounter();
        counter.Visit(e);
        return counter.Count;
    }

    private sealed class NodeCounter : ExpressionVisitor
    {
        public long Count { get; private set; }

        public override System.Linq.Expressions.Expression? Visit(System.Linq.Expressions.Expression? node)
        {
            if (node is not null && ++Count > 5_000_000)
            {
                throw new InvalidOperationException("tree too large");
            }

            return base.Visit(node);
        }
    }
}
