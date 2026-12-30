// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Persistence;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>
/// What a correlated subquery evaluated for the values of the outer rows (<c>Resolver.Domain</c>) keeps, and for which
/// values it is evaluated: those rows are read twice, for the join and for their values, but computed once, and no other
/// value is asked for.
/// </summary>
public class CorrelatedSubqueryDomainTests
{
    private static readonly string[] Tables =
    [
        "CREATE TABLE a (g INT, v INT)",
        "CREATE TABLE b (g INT, v INT)",
    ];

    private const string Less = "(SELECT COUNT(*) FROM b WHERE b.g = t.g AND b.v < t.v)";

    private static CompiledProgram Compile(string sql, params string[] tables) => SqlProgram.Compile(
        [.. tables.Length > 0 ? tables : Tables, "CREATE VIEW o AS " + sql], new HashSet<string>(["o"], StringComparer.Ordinal));

    private static long WeightOf(ZSet<StructuralRow, Z64> rows, params object?[] row) => rows.WeightOf(new StructuralRow(row)).Value;

    // The operators with state, by type.
    private static List<string> Stateful(string sql) =>
        [.. Compile(sql).Circuit.Operators.Where(o => o is ISnapshotable).Select(o => o.GetType().Name).Order(StringComparer.Ordinal)];

    private static List<string> Without(List<string> all, List<string> some)
    {
        var rest = all.ToList();
        Assert.All(some, o => Assert.True(rest.Remove(o), o));
        return rest;
    }

    private static List<JoinPlan> Joins(string sql)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var table in Tables)
        {
            resolver.Resolve(Parser.ParseStatement(table));
        }

        return [.. Nodes(PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query)).OfType<JoinPlan>()];

        static List<LogicalPlan> Nodes(LogicalPlan plan)
        {
            var nodes = new List<LogicalPlan> { plan };
            RankTopK.MapChildren(plan, child =>
            {
                nodes.AddRange(Nodes(child));
                return child;
            });
            return nodes;
        }
    }

    /// <summary>What the subquery adds is the same over a table and over a plan with operators of its own: none of them
    /// is there a second time for the values.</summary>
    [Theory]
    [InlineData("SELECT g, SUM(v) AS v FROM a GROUP BY g")]
    [InlineData("SELECT DISTINCT g, v FROM a")]
    [InlineData("SELECT a.g, c.v FROM a JOIN b AS c ON a.g = c.g")]
    [InlineData("SELECT g, v FROM (SELECT g, SUM(v) AS v FROM a GROUP BY g) AS x UNION ALL SELECT g, v FROM a")]
    public void TheOuterRows_AreComputedOnce(string outer)
    {
        foreach (var form in new[]
        {
            "SELECT g, v, @ AS n FROM (#) AS t",
            "SELECT g, v FROM (#) AS t WHERE v > @",
            "SELECT g, v FROM (#) AS t WHERE EXISTS (SELECT 1 FROM b WHERE b.g = t.g AND b.v < t.v)",
            "SELECT g, v FROM (#) AS t WHERE v NOT IN (SELECT b.v FROM b WHERE b.g = t.g AND b.v < t.v)",
            "SELECT g, v FROM (#) AS t WHERE v = 1 OR EXISTS (SELECT 1 FROM b WHERE b.g = t.g AND b.v < t.v)",
            // The subquery reads another column of them than the query.
            "SELECT v, (SELECT COUNT(*) FROM b WHERE b.v = t.g AND b.g <> t.g) AS n FROM (#) AS t",
        })
        {
            var query = form.Replace("@", Less, StringComparison.Ordinal);
            List<string> Added(string rows) => Without(
                Stateful(query.Replace("#", rows, StringComparison.Ordinal)), Stateful($"SELECT g, v FROM ({rows}) AS t"));
            Assert.Equal(Added("SELECT g, v FROM a"), Added(outer));
        }
    }

    /// <summary>A subquery that equalities alone link is joined on them: the values of the outer rows are not collected, so
    /// there is no join but that of an EXISTS that is a condition of its own.</summary>
    [Theory]
    [InlineData("SELECT g FROM a WHERE v = 0 OR EXISTS (SELECT 1 FROM b WHERE b.g = a.g)", 0)]
    [InlineData("SELECT g FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND (b.v = 1 OR EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v)))", 1)]
    [InlineData("SELECT d FROM days WHERE EXISTS (SELECT 1 FROM e WHERE CAST(e.ts AS DATE) = days.d)", 1)]
    public void EqualitiesAlone_NeedNoDomain(string sql, int joins)
    {
        var q = Compile(sql, [.. Tables, "CREATE TABLE days (d DATE)", "CREATE TABLE e (ts TIMESTAMP)"]);
        Assert.Equal(joins, q.Circuit.Operators.Count(o => o.GetType().Name.StartsWith("BlockedJoinOp", StringComparison.Ordinal)));
    }

    /// <summary>Tables that only the outer row links are joined to its values one after the other: no join is without a
    /// key.</summary>
    [Theory]
    [InlineData("SELECT (SELECT COUNT(*) FROM b, b AS c WHERE b.g = a.g AND c.g = a.g) AS n FROM a")]
    [InlineData("SELECT (SELECT COUNT(*) FROM b, b AS c WHERE c.g = a.g AND b.v = c.v - a.v) AS n FROM a")]
    [InlineData("SELECT (SELECT COUNT(*) FROM b JOIN b AS c ON b.v + a.v = c.v WHERE b.g = a.g) AS n FROM a")]
    [InlineData("SELECT (SELECT COUNT(*) FROM b, b AS c, b AS d WHERE d.g = a.g AND c.g = a.v AND b.g = a.g) AS n FROM a")]
    public void TablesOnlyTheOuterRowLinks_AreNotPairedWithEachOther(string sql)
    {
        var joins = Joins(sql);
        Assert.NotEmpty(joins);
        Assert.All(joins, j => Assert.NotEmpty(j.EquiKeys));
    }

    /// <summary>Nor are tables that no equality links to the outer row, or to each other: a join without a key has the outer
    /// row's values on one side (<see cref="JoinPlan.Spread"/>), so all pairs of two tables are nobody's state. Those that
    /// an equality links are joined on it.</summary>
    [Theory]
    [InlineData("b, b AS c WHERE b.v < a.v AND c.v > a.v", 2, 0)]
    [InlineData("b, b AS c WHERE c.v > a.v AND b.v < c.v", 2, 0)]
    [InlineData("b, b AS c WHERE b.v + c.v < a.v", 2, 0, 1)]
    [InlineData("b, b AS c WHERE b.v > a.v - 9 AND b.v < c.v", 2, 0)]
    [InlineData("b, b AS c WHERE b.v = a.v + 1 AND c.v > a.v", 1, 1)]
    [InlineData("b JOIN b AS c ON b.v < c.v WHERE b.v < a.v", 2, 0)]
    [InlineData("b JOIN b AS c ON b.v < c.v WHERE c.g = a.g AND c.v <> a.v", 1, 1)]
    [InlineData("b JOIN b AS c ON b.v + a.v = c.v WHERE c.g = a.g", 1, 1)]
    [InlineData("b, b AS c, b AS d WHERE b.v < a.v AND c.v > a.v AND d.v <> a.v", 3, 0)]
    [InlineData("b, b AS c, b AS d WHERE b.v < a.v AND c.v > a.v AND c.g = d.g", 2, 1)]
    [InlineData("b, b AS c, b AS d WHERE b.v < a.v AND c.v > a.v AND b.g = d.g", 2, 1)]
    [InlineData("b, b AS c, b AS d WHERE b.v < a.v AND d.g = a.g AND c.g = d.v", 1, 2)]
    [InlineData("b, b AS c WHERE b.g = c.g AND b.v < a.v", 1, 1)]
    public void TablesWithoutAnEquality_ArePairedWithTheOuterValuesOnly(string from, int spread, int keyed, int unconditional = 0)
    {
        // The last join puts the subquery's results beside the outer rows, on the values.
        var joins = Joins($"SELECT (SELECT SUM(b.v) FROM {from}) AS n FROM a");
        Assert.All(joins, j => Assert.Equal(j.EquiKeys.Count == 0, j.Spread));
        Assert.Equal((spread, keyed), (joins.Count(j => j.Spread), joins.Count(j => j.EquiKeys.Count > 0)));
        Assert.Equal(unconditional, joins.Count(j => j.Spread && j.Residual is null));
    }

    /// <summary>A condition on a query further out is evaluated where the rows are joined to the values of the query between, which
    /// are linked to that query already: no table is paired with that query's values for it.</summary>
    [Theory]
    [InlineData("c.g = b.v AND c.v < a.v")]
    [InlineData("c.v < a.v AND c.g = b.v AND c.v <> b.v")]
    [InlineData("c.g = b.g AND EXISTS (SELECT 1 FROM b AS d WHERE d.v = a.v)")]
    public void AConditionOnAQueryFurtherOut_AddsNoJoinWithItsValues(string where) =>
        Assert.DoesNotContain(
            Joins($"SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND EXISTS (SELECT 1 FROM b AS c WHERE {where}))"),
            j => j.Spread);

    /// <summary>Several subqueries of a clause share the outer rows: each adds what the one before it added.</summary>
    [Fact]
    public void EachSubquery_AddsAsMuchAsTheOneBefore()
    {
        const string Rows = "(SELECT g, SUM(v) AS v FROM a GROUP BY g) AS t";
        int Operators(int subqueries) => Stateful("SELECT g, v"
            + string.Concat(Enumerable.Range(1, subqueries).Select(i => $", (SELECT COUNT(*) FROM b WHERE b.g = t.g AND b.v < t.v + {i}) AS n{i}"))
            + " FROM " + Rows).Count;
        var one = Operators(1);
        var two = Operators(2);
        Assert.Equal(two - one, Operators(3) - two);
        Assert.Equal(two - one, Operators(4) - Operators(3));
        Assert.InRange(two - one, 1, one);
    }

    /// <summary>Only the values of the outer rows are asked for, so what would raise for another one does not.</summary>
    [Theory]
    [InlineData("(SELECT 6 / SUM(b.v) FROM b WHERE b.g = a.g GROUP BY b.v)")]
    [InlineData("(SELECT 6 / COUNT(NULLIF(b.v, 0)) FROM b WHERE b.g = a.g AND b.v <> a.v)")]
    [InlineData("(SELECT 6 / b.v FROM b WHERE b.g = a.g AND b.v <> a.v)")]
    [InlineData("(SELECT SUM(6 / b.v) FROM b WHERE b.g = a.g AND b.v <> a.v)")]
    public void AValueNoOuterRowHas_IsNotEvaluated(string subquery)
    {
        var q = Compile($"SELECT a.g, {subquery} AS q FROM a");
        q.Table("a").Insert(1, 7);
        q.Table("b").Insert(1, 2);
        q.Table("b").Insert(2, 0);
        q.Table("b").Insert(3, null);
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 3L) + WeightOf(q.Outputs["o"].CurrentView, 1, 3)
            + WeightOf(q.Outputs["o"].CurrentView, 1, 6L));

        q.Table("a").Insert(2, 7);
        Assert.Throws<DivideByZeroException>(() => q.Step());
    }

    /// <summary>Nor is the value of an outer row that the rest of the WHERE drops.</summary>
    [Fact]
    public void AValueOfARowTheWhereDrops_IsNotEvaluated()
    {
        var q = Compile("SELECT a.g FROM a WHERE (SELECT 6 / SUM(b.v) FROM b WHERE b.g = a.g AND b.v <= a.v) > 0 AND a.v = 1");
        q.Table("a").Insert(1, 1);
        q.Table("a").Insert(2, 0);
        q.Table("b").Insert(1, 1);
        q.Table("b").Insert(2, 0);
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1));

        q.Table("a").Insert(2, 1);
        Assert.Throws<DivideByZeroException>(() => q.Step());
    }

    /// <summary>Nor is that of a row the clock has passed: a comparison with NOW() is one more conjunct.</summary>
    [Theory]
    [InlineData("a.v IN (SELECT 6 / b.v FROM b WHERE b.g = a.g AND b.v < a.v)")]
    [InlineData("a.v NOT IN (SELECT 6 / b.v FROM b WHERE b.g = a.g AND b.v < a.v)")]
    [InlineData("EXISTS (SELECT b.v FROM b WHERE b.g = a.g AND b.v < a.v GROUP BY b.v HAVING 6 / b.v > 0)")]
    [InlineData("(SELECT SUM(6 / b.v) FROM b WHERE b.g = a.g AND b.v < a.v) > 0")]
    public void AValueOfARowTheClockHasPassed_IsNotEvaluated(string conjunct)
    {
        const long Hour = 3_600_000_000;
        var q = Compile(
            $"SELECT a.g FROM a WHERE a.ts > NOW() - INTERVAL '1' HOUR AND {conjunct}",
            "CREATE TABLE a (g INT, v INT, ts TIMESTAMP NOT NULL)", Tables[1]);
        q.AdvanceClock(10 * Hour);
        q.Table("a").Insert(1, 1, new Timestamp(Hour));
        q.Table("b").Insert(1, 0);
        q.Step();
        Assert.Empty(q.Outputs["o"].CurrentView);

        q.Table("a").Insert(1, 1, new Timestamp(10 * Hour));
        Assert.Throws<DivideByZeroException>(() => q.Step());
    }

    /// <summary>A comparison with NOW() whose time may raise stays behind the subqueries, as any conjunct that may.</summary>
    [Fact]
    public void AComparisonWithNowThatMayRaise_IsNotMovedBeforeTheSubquery()
    {
        const long Hour = 3_600_000_000;
        var q = Compile(
            "SELECT a.g FROM a WHERE CAST(a.ts AS TIMESTAMP) > NOW() - INTERVAL '1' HOUR AND EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v < a.v)",
            "CREATE TABLE a (g INT, v INT, ts VARCHAR NOT NULL)", Tables[1]);
        q.AdvanceClock(10 * Hour);
        q.Table("a").Insert(1, 1, "no time");
        q.Table("a").Insert(2, 1, "1970-01-01 10:00:00");
        q.Table("b").Insert(2, 0);
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 2));
    }

    /// <summary>What may raise is not moved in front of what keeps rows from it.</summary>
    [Theory]
    [InlineData("SELECT (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v IN (SELECT c.v FROM b AS c WHERE c.g = 9) AND 6 / b.v > a.v) AS n FROM a")]
    [InlineData("SELECT (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v IN (SELECT c.v FROM b AS c WHERE c.g = 9 * a.g) AND 6 / b.v > a.v) AS n FROM a")]
    [InlineData("SELECT (SELECT COUNT(*) FROM b, b AS c WHERE b.g = a.g AND c.g = 3 * b.v AND 6 / b.v > a.v) AS n FROM a")]
    [InlineData("SELECT (SELECT COUNT(*) FROM (SELECT b.v FROM b WHERE b.g = a.g AND b.v IN (SELECT c.v FROM b AS c WHERE c.g = 9)) AS u WHERE 6 / u.v > a.v) AS n FROM a")]
    [InlineData("SELECT (SELECT COUNT(*) FROM (SELECT b.v, (SELECT MAX(c.v) FROM b AS c WHERE c.g = b.v) AS m FROM b WHERE b.g = a.g AND b.v <> a.v) AS u WHERE 6 / u.v > 0) AS n FROM a")]
    [InlineData("SELECT (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v > a.v AND 6 / b.v > 0) AS n FROM a")]
    [InlineData("SELECT (SELECT COUNT(*) FROM b, b AS c WHERE b.g = a.g AND c.g = 9 AND b.v > a.v AND 6 / b.v > 0) AS n FROM a")]
    public void AConjunctThatMayRaise_StaysBehindTheOthers(string sql)
    {
        var q = Compile(sql);
        q.Table("a").Insert(1, 0);
        q.Table("b").Insert(1, 0);
        q.Table("b").Insert(1, 3);
        q.Table("b").Insert(9, 3);
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1L));
    }

    /// <summary>Nor where the subquery's rows are paired with every value, on one worker or on several.</summary>
    [Theory]
    [InlineData("b.v <> 0 AND 6 / b.v > a.v")]
    [InlineData("b.v > a.v AND 6 / b.v > 0")]
    [InlineData("b.v > a.v AND 6 / b.v > a.v AND 6 / (b.v - a.v) > 0")]
    [InlineData("b.v IN (SELECT c.v FROM b AS c WHERE c.g = 9) AND 6 / (b.v - a.v) > 0")]
    [InlineData("b.v IN (SELECT c.v FROM b AS c WHERE c.g > a.g) AND 6 / (b.v - a.v) > 0")]
    public void APairOneConjunctKeepsOut_RaisesNothingInTheNext(string where)
    {
        string[] sql = [.. Tables, $"CREATE VIEW o AS SELECT (SELECT COUNT(*) FROM b WHERE {where}) AS n FROM a"];
        var outputs = new HashSet<string>(["o"], StringComparer.Ordinal);
        for (var workers = 1; workers <= 4; workers++)
        {
            Assert.True(SqlProgram.TryCompileParallel(sql, outputs, workers, out var q));
            using (q)
            {
                q!.Table("a").Insert(1, 0);
                q.Table("b").Insert(1, 0);
                q.Table("b").Insert(1, 3);
                q.Table("b").Insert(9, 3);
                q.Step();
                Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 2L));
            }
        }
    }

    /// <summary>Without an outer row there is nothing to evaluate a conjunct for, also one that reads the subquery's row
    /// alone.</summary>
    [Theory]
    [InlineData("b WHERE b.v > a.v AND 6 / b.v > 0")]
    [InlineData("b WHERE 6 / b.v > 0 AND b.v > a.v")]
    [InlineData("b WHERE b.g = a.g AND b.v > a.v AND 6 / b.v > 0")]
    [InlineData("b, b AS c WHERE b.v > a.v AND c.v < a.v AND 6 / b.v > c.v")]
    public void WithoutAnOuterRow_NoConjunctRaises(string from)
    {
        var q = Compile($"SELECT (SELECT COUNT(*) FROM {from}) AS n FROM a");
        q.Table("b").Insert(1, 0);
        q.Step();
        Assert.Empty(q.Outputs["o"].CurrentView);
    }

    /// <summary>A conjunct of the outer WHERE that may raise is computed for the rows a subquery beside it leaves.</summary>
    [Fact]
    public void AnOuterConjunctThatMayRaise_IsNotMovedBeforeTheSubquery()
    {
        var q = Compile("SELECT a.g FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v < a.v) AND 6 / a.v > 0");
        q.Table("a").Insert(1, 0);
        q.Table("a").Insert(1, 3);
        q.Table("b").Insert(1, 0);
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1));
    }

    /// <summary>A scalar subquery without an aggregate has at most one row for an outer row, or the step fails: for the
    /// outer rows there are.</summary>
    [Fact]
    public void ASecondRow_FailsTheStepOfAnOuterRowThatAsks()
    {
        var q = Compile("SELECT a.g, (SELECT b.v FROM b WHERE b.g = a.g) AS q FROM a");
        q.Table("a").Insert(1, 0);
        q.Table("a").Insert(3, 0);
        q.Table("b").Insert(1, 5);
        q.Table("b").Insert(2, 5);
        q.Table("b").Insert(2, 6);
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 5));
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 3, null));

        // The second row goes and another comes in one step: still one.
        q.Table("b").Delete(1, 5);
        q.Table("b").Insert(1, 7);
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 7));

        q.Table("a").Insert(2, 0);
        Assert.ThrowsAny<Exception>(() => q.Step());
    }

    /// <summary>An aggregate is that of the query around it if a subquery in its argument reads that query. DuckDB takes this
    /// one for the outer query's and refuses it; PostgreSQL does not. No column of b can be NULL, so an IN's value does not
    /// read its left side again.</summary>
    [Theory]
    [InlineData("MAX(a.v + (SELECT COUNT(*) FROM b AS c WHERE c.g = b.v))", 7)]
    [InlineData("SUM(CASE WHEN EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v) THEN a.v ELSE 1 END)", 6)]
    [InlineData("SUM(CASE WHEN b.v IN (SELECT c.g FROM b AS c) THEN a.v ELSE 1 END)", 6)]
    public void AnAggregate_IsOfTheQueryASubqueryInItReads(string aggregate, long value)
    {
        var q = Compile(
            $"SELECT a.g, a.v, (SELECT {aggregate} FROM b WHERE b.g = a.g) AS x FROM a", Tables[0], "CREATE TABLE b (g INT NOT NULL, v INT NOT NULL)");
        q.Table("a").Insert(1, 5);
        foreach (var (g, v) in new[] { (1, 2), (1, 9), (2, 0), (2, 1) })
        {
            q.Table("b").Insert(g, v);
        }

        q.Step();
        Assert.Contains(q.Outputs["o"].CurrentView, r => r.Value.Value == 1 && Convert.ToInt64(r.Key[2], System.Globalization.CultureInfo.InvariantCulture) == value);
    }

    /// <summary>Tables an equality links to each other are joined on it before the outer row's values are compared with
    /// them.</summary>
    [Theory]
    [InlineData("b, b AS c WHERE b.g = c.g AND b.v < a.v")]
    [InlineData("b, b AS c WHERE b.v < a.v AND b.g = c.g AND c.v > a.v")]
    public void TablesAnEqualityLinks_AreJoinedOnItFirst(string from) =>
        Assert.True(Joins($"SELECT (SELECT SUM(b.v) FROM {from}) AS n FROM a")[0].Spread);

    /// <summary>Of two tables that only the outer row links, each keeps its own conditions, also the one that is joined second.</summary>
    [Theory]
    [InlineData("c.g = a.g AND b.v = c.v - a.v AND b.g > 0", 22)]
    [InlineData("c.g = a.g AND b.v = c.v - a.v AND b.g < 2", 2)]
    [InlineData("b.g = a.g AND c.v = b.v - a.v AND c.g > 0", 11)]
    public void OfTwoTables_EachKeepsItsOwnConditions(string where, long value)
    {
        var q = Compile($"SELECT a.g, (SELECT SUM(10 * b.g + c.v) FROM b, b AS c WHERE {where}) AS s FROM a");
        q.Table("a").Insert(1, 1);
        foreach (var (g, v) in new[] { (1, 2), (0, 1), (2, 1) })
        {
            q.Table("b").Insert(g, v);
        }

        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, value));
    }

    /// <summary>An outer NULL is a value of the domain like any other: two sides that both read it meet at it.</summary>
    [Fact]
    public void TwoSidesThatReadANull_MeetAtIt()
    {
        var q = Compile(
            "SELECT g, v, (SELECT COUNT(*) FROM (SELECT b.v FROM b WHERE b.g = a.g AND (a.v IS NULL OR b.v <> a.v)) AS p "
            + "JOIN (SELECT b.v FROM b WHERE b.g = a.g) AS q ON p.v = q.v) AS n FROM a");
        q.Table("a").Insert(1, null);
        q.Table("a").Insert(1, 5);
        q.Table("b").Insert(1, 5);
        q.Table("b").Insert(1, 6);
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, null, 2L));
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 5, 1L));
    }

    /// <summary>What only the innermost of three levels reads is the outermost row's column there too.</summary>
    [Fact]
    public void TheInnermostOfThreeLevels_ReadsTheOutermostRow()
    {
        var q = Compile(
            "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v "
            + "AND EXISTS (SELECT 1 FROM b AS d WHERE d.v = a.v + 1)))");
        foreach (var v in new[] { 1, 3, 4 })
        {
            q.Table("a").Insert(1, v);
        }

        foreach (var (g, v) in new[] { (1, 2), (2, 0), (5, 4) })
        {
            q.Table("b").Insert(g, v);
        }

        q.Step();
        Assert.Equal((1, 1, 0), (
            WeightOf(q.Outputs["o"].CurrentView, 1, 1), WeightOf(q.Outputs["o"].CurrentView, 1, 3), WeightOf(q.Outputs["o"].CurrentView, 1, 4)));
    }

    /// <summary>A simple CASE has its operand once for each WHEN: a subquery in it is still one.</summary>
    [Theory]
    [InlineData("SUM(CASE EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v) WHEN TRUE THEN b.v WHEN FALSE THEN 0 END)", 2)]
    [InlineData("SUM(CASE EXISTS (SELECT 1 FROM b AS c) WHEN TRUE THEN b.v WHEN FALSE THEN 0 END)", 11)]
    [InlineData("SUM(CASE b.v IN (SELECT c.g FROM b AS c) WHEN TRUE THEN b.v WHEN FALSE THEN 0 END)", 2)]
    public void ASubqueryOfASimpleCase_IsOne(string aggregate, long value)
    {
        var q = Compile($"SELECT a.g, (SELECT {aggregate} FROM b WHERE b.g = a.g) AS x FROM a");
        q.Table("a").Insert(1, 5);
        foreach (var (g, v) in new[] { (1, 2), (1, 9), (2, 0), (2, 1) })
        {
            q.Table("b").Insert(g, v);
        }

        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, value));
    }

    /// <summary>A comparison with NOW() lets the rows of a combination come and go as it does without one.</summary>
    [Fact]
    public void AComparisonWithNow_WorksForEachCombination()
    {
        const long Hour = 3_600_000_000;
        var q = Compile(
            "SELECT a.g, a.v, (SELECT COUNT(*) FROM e WHERE e.g = a.g AND e.v < a.v AND e.ts > NOW() - INTERVAL '1' HOUR) AS n FROM a",
            Tables[0], "CREATE TABLE e (g INT, v INT, ts TIMESTAMP NOT NULL)");
        q.AdvanceClock(10 * Hour);
        q.Table("a").Insert(1, 5);
        q.Table("a").Insert(1, 1);
        q.Table("e").Insert(1, 0, new Timestamp(10 * Hour));
        q.Table("e").Insert(1, 3, new Timestamp((10 * Hour) + 100));
        q.Table("e").Insert(1, 3, new Timestamp(Hour));
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 5, 2L));
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 1, 1L));

        q.AdvanceClock((11 * Hour) + 50);
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 5, 1L));
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 1, 0L));

        // An outer value that comes later sees the rows still in the window.
        q.Table("a").Insert(1, 4);
        q.Step();
        Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 4, 1L));
    }

    /// <summary>A comparison with NOW() keeps the rows that will leave, with the outer values before them if what is below it
    /// reads the outer row. A checkpoint holds them all, and they leave after a restart as they would have without one.</summary>
    [Theory]
    [InlineData("e WHERE e.g = a.g AND e.v < a.v AND e.ts > NOW() - INTERVAL '1' HOUR")]
    [InlineData("(SELECT v, ts FROM e WHERE e.g = a.g AND e.v < a.v) AS x WHERE x.ts > NOW() - INTERVAL '1' HOUR")]
    [InlineData("(SELECT DISTINCT e.v + a.v AS s, ts FROM e WHERE e.g = a.g) AS x WHERE x.ts > NOW() - INTERVAL '1' HOUR AND x.s < 2 * a.v")]
    public async Task AComparisonWithNow_GoesOnAfterARestart(string from)
    {
        const long Hour = 3_600_000_000;
        CompiledProgram Program() => SqlProgram.Compile(
            [Tables[0], "CREATE TABLE e (g INT, v INT, ts TIMESTAMP NOT NULL)", $"CREATE VIEW o AS SELECT a.g, a.v, (SELECT COUNT(*) FROM {from}) AS n FROM a"],
            new HashSet<string>(["o"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
        var directory = Path.Combine(Path.GetTempPath(), "dbspnet-domain-now-" + Guid.NewGuid().ToString("N"));
        try
        {
            var before = Program();
            before.AdvanceClock(10 * Hour);
            before.Table("a").Insert(1, 5);
            before.Table("a").Insert(null, 7);
            before.Table("e").Insert(1, 0, new Timestamp(10 * Hour));
            before.Table("e").Insert(1, 3, new Timestamp((10 * Hour) + 100));
            before.Step();
            await Snapshot.WriteAsync(before.Circuit, directory);

            var after = Program();
            await Snapshot.ReadAsync(after.Circuit, directory);
            foreach (var q in new[] { before, after })
            {
                q.AdvanceClock((11 * Hour) + 50);
                q.Step();
                Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 5, 1L));
                Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, null, 7, 0L));
                q.AdvanceClock(12 * Hour);
                q.Step();
                Assert.Equal(1, WeightOf(q.Outputs["o"].CurrentView, 1, 5, 0L));
            }
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                TestDirectory.Delete(directory);
            }
        }
    }

    /// <summary>What joins the outer values, or what was joined to them, to every row there is, has its pairs spread over
    /// the workers. An outer join has not: a row without a partner would be filled up on every worker that keeps it.</summary>
    [Theory]
    [InlineData("(SELECT v FROM b WHERE b.v < a.v) AS x CROSS JOIN b AS c", 2)]
    [InlineData("b AS c CROSS JOIN (SELECT v FROM b WHERE b.v < a.v) AS x", 2)]
    [InlineData("(SELECT v FROM b WHERE b.v < a.v) AS x LEFT JOIN b AS c ON c.v > x.v", 1)]
    [InlineData("b AS c RIGHT JOIN (SELECT v FROM b WHERE b.v < a.v) AS x ON c.v > x.v", 1)]
    [InlineData("(SELECT v FROM b WHERE b.v < a.v) AS x JOIN b AS c ON c.v = x.v", 1)]
    [InlineData("(SELECT v FROM b WHERE b.g = a.g) AS x JOIN b AS c ON c.v = x.v", 0)]
    [InlineData("b WHERE b.g = a.g AND b.v < a.v", 0)]
    public void JoinsWithoutAKeyBesideTheOuterValues_AreSpread(string from, int spread)
    {
        var program = SqlProgram.Resolve(
            [.. Tables, $"CREATE VIEW o AS SELECT a.g, (SELECT COUNT(*) FROM {from}) AS n FROM a"], new HashSet<string>(["o"], StringComparer.Ordinal));
        Assert.Equal(spread, PlanFingerprint.Describe(program.Views[0].Query).Split("Spread=true").Length - 1);
    }
}
