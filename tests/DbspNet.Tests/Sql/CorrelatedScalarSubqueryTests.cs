// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text.RegularExpressions;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Coverage for correlated scalar subqueries — e.g.
/// <c>WHERE x &gt; (SELECT MAX(y) FROM t WHERE t.k = outer.k)</c>. The
/// resolver decorrelates by stripping the equi-correlation conjunct from
/// the inner WHERE, prepending the correlation columns to the inner
/// aggregate's GROUP BY, and emitting a
/// <see cref="CorrelatedScalarSubqueryJoinPlan"/> that compiles to a
/// multi-column-key LEFT JOIN. Outer rows whose correlation key matches no
/// inner group get the subquery's value over no rows appended: NULL for
/// <c>MAX</c>, 0 for <c>COUNT(*)</c> (the decorrelation "COUNT bug" when
/// it is NULL).
/// </summary>
public class CorrelatedScalarSubqueryTests
{
    private static CompiledQuery Compile(string[] ddl, string query)
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        foreach (var s in ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
        return PlanToCircuit.Compile(plan);
    }

    private static LogicalPlan Plan(string[] ddl, string query)
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        foreach (var s in ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
    }

    private static long WeightOf(ZSet<StructuralRow, Z64> z, params object?[] row) =>
        z.WeightOf(new StructuralRow(SqlTestHelpers.EncodeStrings(row))).Value;

    // ---------- Resolver ----------

    [Fact]
    public void Resolver_CorrelatedScalar_LiftsToCorrelatedJoinPlan()
    {
        // ProjectPlan → FilterPlan(x > $sub) → CorrelatedScalarSubqueryJoinPlan(...).
        var plan = Plan(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
            ],
            "SELECT cust FROM orders WHERE amt > (SELECT MAX(amt) FROM vips WHERE vips.region = orders.region)");

        var project = Assert.IsType<ProjectPlan>(plan);
        var filter = Assert.IsType<FilterPlan>(project.Input);
        var csp = Assert.IsType<CorrelatedScalarSubqueryJoinPlan>(filter.Input);
        Assert.Single(csp.CorrelationKeys);
        // Scalar column is the last column of the inner Subquery's schema.
        Assert.Equal(csp.Subquery.Schema.Count - 1, csp.ScalarColumnIndex);
    }

    [Fact]
    public void Resolver_UncorrelatedScalar_StillUsesUncorrelatedBatch()
    {
        // Sanity: the WrapWithScalarSubqueries refactor didn't change the
        // uncorrelated path. Uncorrelated subqueries stay in a
        // ScalarSubqueryJoinPlan.
        var plan = Plan(
            [
                "CREATE TABLE orders (amt INT NOT NULL)",
                "CREATE TABLE thresh (v INT NOT NULL)",
            ],
            "SELECT amt FROM orders WHERE amt > (SELECT MAX(v) FROM thresh)");

        var project = Assert.IsType<ProjectPlan>(plan);
        var filter = Assert.IsType<FilterPlan>(project.Input);
        Assert.IsType<ScalarSubqueryJoinPlan>(filter.Input);
    }

    [Fact]
    public void Resolver_CorrelatedNonAggregate_Rejected()
    {
        var ex = Assert.Throws<ResolveException>(() => Plan(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL)",
            ],
            "SELECT cust FROM orders WHERE cust > (SELECT vid FROM vips WHERE vips.region = orders.region)"));
        Assert.Contains("aggregate", ex.Message);
    }

    [Fact]
    public void Resolver_CorrelationInsideAggregate_Rejected()
    {
        // Correlation refs inside an aggregate argument fall out as
        // "unknown column" because CollectAggregatesInto doesn't thread the
        // outerSchema (correlation in aggregates isn't supported in v1
        // anyway). Either error shape is acceptable as a rejection signal.
        Assert.Throws<ResolveException>(() => Plan(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
            ],
            "SELECT cust FROM orders WHERE cust > (SELECT MAX(amt + orders.region) FROM vips WHERE vips.region = orders.region)"));
    }

    [Fact]
    public void Resolver_NonEquiCorrelation_Rejected()
    {
        var ex = Assert.Throws<ResolveException>(() => Plan(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
            ],
            "SELECT cust FROM orders WHERE amt > (SELECT MAX(amt) FROM vips WHERE vips.region > orders.region)"));
        Assert.Contains("equi-correlation", ex.Message);
    }

    // ---------- End-to-end ----------

    [Fact]
    public void CorrelatedScalar_InWhere_FiltersByPerRegionMax()
    {
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
            ],
            "SELECT cust, amt FROM orders " +
            "WHERE amt > (SELECT MAX(amt) FROM vips WHERE vips.region = orders.region)");

        // Region 1: max VIP amt = 100. Orders 200 passes; 50 doesn't.
        q.Table("orders").Insert(1, 1, 200);
        q.Table("orders").Insert(2, 1, 50);
        // Region 2: no VIP. The subquery is NULL → predicate NULL → row dropped.
        q.Table("orders").Insert(3, 2, 999);
        q.Table("vips").Insert(99, 1, 100);
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 1, 200));
        Assert.Equal(1, q.Current.Count);
    }

    [Fact]
    public void CorrelatedScalar_InSelect_AppendsPerRegionMax()
    {
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
            ],
            "SELECT cust, (SELECT MAX(amt) FROM vips WHERE vips.region = orders.region) AS max_vip " +
            "FROM orders");

        q.Table("orders").Insert(1, 1);
        q.Table("orders").Insert(2, 2);
        q.Table("vips").Insert(99, 1, 100);
        q.Table("vips").Insert(98, 1, 50);
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 1, 100));
        // Region 2: no VIP → NULL.
        Assert.Equal(1, WeightOf(q.Current, 2, null));
        Assert.Equal(2, q.Current.Count);
    }

    [Fact]
    public void CorrelatedScalar_Retracts_WhenInnerGroupLosesItsMax()
    {
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
            ],
            "SELECT cust, (SELECT MAX(amt) FROM vips WHERE vips.region = orders.region) AS max_vip " +
            "FROM orders");

        q.Table("orders").Insert(1, 1);
        q.Table("vips").Insert(99, 1, 100);
        q.Step();
        Assert.Equal(1, WeightOf(q.Current, 1, 100));

        // Insert a higher VIP — max flips from 100 to 200.
        q.Table("vips").Insert(98, 1, 200);
        q.Step();
        Assert.Equal(-1, WeightOf(q.Current, 1, 100));
        Assert.Equal(1, WeightOf(q.Current, 1, 200));

        // Retract the lone region-1 VIPs entirely — max → NULL.
        q.Table("vips").Delete(99, 1, 100);
        q.Table("vips").Delete(98, 1, 200);
        q.Step();
        Assert.Equal(-1, WeightOf(q.Current, 1, 200));
        Assert.Equal(1, WeightOf(q.Current, 1, null));
    }

    [Fact]
    public void CorrelatedScalar_NullOuterKey_AppendsNull()
    {
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
            ],
            "SELECT cust, (SELECT MAX(amt) FROM vips WHERE vips.region = orders.region) AS max_vip " +
            "FROM orders");

        q.Table("orders").Insert(1, 1);
        q.Table("orders").Insert(2, null);  // NULL outer key — joins to nothing.
        q.Table("vips").Insert(99, 1, 100);
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 1, 100));
        Assert.Equal(1, WeightOf(q.Current, 2, null));
        Assert.Equal(2, q.Current.Count);
    }

    [Fact]
    public void CorrelatedScalar_DuplicateInExpression_DedupedAcrossSemiJoinLayers()
    {
        // Reference-equal SubqueryExpression appearing twice in WHERE
        // shouldn't add the same correlated-LEFT-JOIN layer twice. The
        // resolver's dedup map keys by reference, so two parsed-once
        // subquery references share a binding.
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
            ],
            "SELECT cust, amt FROM orders " +
            "WHERE amt > (SELECT MAX(amt) FROM vips WHERE vips.region = orders.region) " +
            "AND amt < (SELECT MAX(amt) FROM vips WHERE vips.region = orders.region) + 1000");

        q.Table("orders").Insert(1, 1, 150);  // > 100, < 1100 — passes.
        q.Table("orders").Insert(2, 1, 50);   // ≤ 100 — fails first predicate.
        q.Table("vips").Insert(99, 1, 100);
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 1, 150));
        Assert.Equal(1, q.Current.Count);
    }

    // ---------- No matching row: the subquery's value over no rows ----------

    private static readonly string[] EdgesAndStarts =
    [
        "CREATE TABLE starts (x INT NOT NULL)",
        "CREATE TABLE edges (src INT, dst INT NOT NULL)",
    ];

    [Fact]
    public void Resolver_EmptyValue_IsTheScalarOverTheEmptySetRow()
    {
        static CorrelatedScalarSubqueryJoinPlan Csp(string sql)
        {
            var project = Assert.IsType<ProjectPlan>(Plan(EdgesAndStarts, sql));
            return Assert.IsType<CorrelatedScalarSubqueryJoinPlan>(project.Input);
        }

        var count = Assert.IsType<ResolvedLiteral>(Csp(
            "SELECT (SELECT COUNT(*) FROM starts s WHERE s.x = e.src) FROM edges e").EmptyValue);
        Assert.Equal(0L, count.Value);
        var max = Assert.IsType<ResolvedLiteral>(Csp(
            "SELECT (SELECT MAX(s.x) FROM starts s WHERE s.x = e.src) FROM edges e").EmptyValue);
        Assert.Null(max.Value);

        // Grouped by its own key, the subquery has no row at all: NULL.
        Assert.Null(Csp(
            "SELECT (SELECT COUNT(*) FROM starts s WHERE s.x = e.src GROUP BY s.x) FROM edges e").EmptyValue);
    }

    /// <summary>A scalar that may raise is the join's (issue #183): the subquery is the aggregate alone. Every other plan
    /// is what it was, and so is its fingerprint: the property is not in it.</summary>
    [Theory]
    [InlineData("SELECT 6 / COUNT(s.x) FROM starts s WHERE s.x = e.src", true, 1)]
    [InlineData("SELECT SUM(s.x) / COUNT(s.x) + MAX(s.x) FROM starts s WHERE s.x = e.src", true, 3)]
    [InlineData("SELECT COUNT(*) FROM starts s WHERE s.x = e.src", false, 1)]
    [InlineData("SELECT COALESCE(MAX(s.x), 7) FROM starts s WHERE s.x = e.src", false, 1)]
    [InlineData("SELECT 6 / COUNT(s.x) FROM starts s WHERE s.x = e.src GROUP BY s.x", false, 1)]
    public void Resolver_AScalarThatMayRaise_IsTheJoins(string subquery, bool computed, int aggregates)
    {
        var plan = Plan(EdgesAndStarts, $"SELECT ({subquery}) FROM edges e");
        var join = Assert.IsType<CorrelatedScalarSubqueryJoinPlan>(Assert.IsType<ProjectPlan>(plan).Input);
        Assert.Equal(computed, join.Value is not null);
        Assert.Equal(aggregates, (computed ? Assert.IsType<AggregatePlan>(join.Subquery) : AggregateUnder(Assert.IsType<ProjectPlan>(join.Subquery).Input)).Aggregates.Count);
        var text = PlanFingerprint.Describe(plan);
        var literals = Regex.Count(text, @"\bResolvedLiteral\{"); // the other record with a property of this name
        Assert.Equal(computed ? 1 : 0, Regex.Count(text, @"\bValue=") - literals);
    }

    // Below the check that a grouped subquery has one row, where there is one.
    private static AggregatePlan AggregateUnder(LogicalPlan plan) => plan switch
    {
        FilterPlan filter => AggregateUnder(filter.Input),
        JoinPlan check => AggregateUnder(check.Left),
        ProjectPlan project => AggregateUnder(project.Input),
        _ => Assert.IsType<AggregatePlan>(plan),
    };

    /// <summary>
    /// The scalar of each query below for every edge of <c>edges = {(4,5), (0,4), (3,5), (NULL,6)}</c>
    /// with <c>starts = {4}</c>, as DuckDB 2.0.1 computes it: an outer row no start matches, also the
    /// one whose key is NULL, reads the subquery over no rows.
    /// </summary>
    [Theory]
    [InlineData("COUNT(*)", 1L, 0L)]
    [InlineData("COUNT(s.x) * 10 + 1", 11L, 1L)]
    [InlineData("MAX(s.x)", 4, null)]
    [InlineData("SUM(s.x)", 4L, null)]
    [InlineData("COALESCE(SUM(s.x), 7)", 4L, 7L)]
    [InlineData("CASE WHEN COUNT(*) = 0 THEN 'none' ELSE 'some' END", "some", "none")]
    public void NoMatchingRow_ReadsTheSubqueryOverNoRows(string scalar, object matched, object? unmatched)
    {
        var sql = $"SELECT e.dst, (SELECT {scalar} FROM starts s WHERE s.x = e.src) AS c FROM edges e";
        var q = Compile(EdgesAndStarts, sql);
        q.Table("starts").Insert(4);
        q.Table("edges").Insert(4, 5);
        q.Table("edges").Insert(0, 4);
        q.Table("edges").Insert(3, 5);
        q.Table("edges").Insert(null, 6);
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 5, matched));
        Assert.Equal(1, WeightOf(q.Current, 4, unmatched));
        Assert.Equal(1, WeightOf(q.Current, 6, unmatched));
        Assert.Equal(1, WeightOf(q.Current, 5, unmatched));
        Assert.Equal(4, q.Current.Sum(kv => kv.Value.Value));
        Assert.True(SameRows(q.Current, Batch(sql, [4], [(4, 5), (0, 4), (3, 5), (null, 6)])));
    }

    [Fact]
    public void CountEqualsZero_KeepsTheUnmatchedRows_AndFollowsTheirMatches()
    {
        var q = Compile(EdgesAndStarts,
            "SELECT e.src, e.dst FROM edges e WHERE (SELECT COUNT(*) FROM starts s WHERE s.x = e.src) = 0");
        q.Table("starts").Insert(4);
        q.Table("edges").Insert(4, 5);
        q.Table("edges").Insert(0, 4);
        q.Step();
        Assert.Equal(1, WeightOf(q.Current, 0, 4));
        Assert.Equal(1, q.Current.Count);

        // A start for 0: its edge now has a match and leaves; the last start for 4 goes: 4's edge comes.
        q.Table("starts").Insert(0);
        q.Table("starts").Delete(4);
        q.Step();
        Assert.Equal(-1, WeightOf(q.Current, 0, 4));
        Assert.Equal(1, WeightOf(q.Current, 4, 5));
        Assert.Equal(2, q.Current.Count);
    }

    /// <summary>
    /// The subquery's value is a column joined to every outer row, so it is computed whether or not the
    /// CASE around it reads it, as documented in docs/skipped.md: a division by a count of zero fails the
    /// step even for a row the guard excludes, and NULLIF avoids it.
    /// </summary>
    [Fact]
    public void AGuardAroundTheSubquery_DoesNotGuardItsValue_ButNullIfDoes()
    {
        static string Sql(string divisor) =>
            "SELECT e.dst, CASE WHEN e.src = 4 THEN " +
            $"(SELECT 100 / {divisor} FROM starts s WHERE s.x = e.src) END AS c FROM edges e";

        foreach (var optimize in new[] { false, true })
        {
            CompiledQuery Fill(string sql)
            {
                var plan = Plan(EdgesAndStarts, sql);
                var q = PlanToCircuit.Compile(optimize ? PlanOptimizer.Optimize(plan) : plan);
                q.Table("starts").Insert(4);
                q.Table("edges").Insert(4, 5);
                q.Table("edges").Insert(0, 6);   // no start: the guard is false and the count is 0
                return q;
            }

            var unguarded = Fill(Sql("COUNT(*)"));
            Assert.Throws<DivideByZeroException>(() => unguarded.Step());

            var guarded = Fill(Sql("NULLIF(COUNT(*), 0)"));
            guarded.Step();
            Assert.Equal(1, WeightOf(guarded.Current, 5, 100L));
            Assert.Equal(1, WeightOf(guarded.Current, 6, null));
            Assert.Equal(2, guarded.Current.Count);
        }

        // The batch oracle agrees.
        Assert.Throws<DivideByZeroException>(() => Batch(Sql("COUNT(*)"), [4], [(4, 5), (0, 6)]));
        Assert.Equal(2, Batch(Sql("NULLIF(COUNT(*), 0)"), [4], [(4, 5), (0, 6)]).Count);
    }

    /// <summary>A bound over the correlation is refused by the resolver, in every form a subquery takes; it
    /// used to pass as uncorrelated and fail in the compiler ("internal: ResolvedCorrelationRef ...").</summary>
    [Theory]
    [InlineData("SELECT e.dst, (SELECT s.x FROM starts s WHERE s.x = e.src LIMIT 1) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT s.x FROM starts s WHERE s.x = e.src ORDER BY s.x LIMIT 1) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT s.x FROM starts s WHERE s.x = e.src ORDER BY s.x + 1 LIMIT 1) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT COUNT(*) FROM starts s WHERE s.x = e.src LIMIT 1) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT s.x FROM starts s WHERE s.x = e.src OFFSET 1) AS c FROM edges e")]
    [InlineData("SELECT e.dst FROM edges e WHERE e.dst > (SELECT s.x FROM starts s WHERE s.x = e.src LIMIT 1)")]
    [InlineData("SELECT e.dst FROM edges e WHERE e.dst IN (SELECT s.x FROM starts s WHERE s.x = e.src LIMIT 1)")]
    [InlineData("SELECT e.dst FROM edges e WHERE e.dst NOT IN (SELECT s.x FROM starts s WHERE s.x = e.src LIMIT 1)")]
    [InlineData("SELECT e.dst FROM edges e WHERE EXISTS (SELECT s.x FROM starts s WHERE s.x = e.src LIMIT 1)")]
    [InlineData("SELECT e.dst FROM edges e WHERE NOT EXISTS (SELECT s.x FROM starts s WHERE s.x = e.src LIMIT 1)")]
    [InlineData("SELECT e.dst, EXISTS (SELECT s.x FROM starts s WHERE s.x = e.src LIMIT 1) AS c FROM edges e")]
    [InlineData("SELECT e.dst, e.dst IN (SELECT s.x FROM starts s WHERE s.x = e.src LIMIT 1) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT COUNT(*) FROM (SELECT x FROM starts WHERE x = e.src LIMIT 1) s WHERE s.x = e.src) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT COUNT(*) FROM (SELECT x FROM starts WHERE x = e.src LIMIT 1) s) AS c FROM edges e")]
    [InlineData("SELECT e.dst FROM edges e WHERE e.dst IN (SELECT s.x FROM (SELECT x FROM starts WHERE x = e.src LIMIT 1) s WHERE s.x = e.src)")]
    [InlineData("SELECT e.dst FROM edges e WHERE EXISTS (SELECT s.x FROM (SELECT x FROM starts WHERE x = e.src LIMIT 1) s WHERE s.x = e.src)")]
    public void ALimitOverTheCorrelation_IsNotSupported(string sql)
    {
        var e = Assert.Throws<ResolveException>(() => Plan(EdgesAndStarts, sql));
        Assert.Contains("LIMIT / OFFSET inside a correlated subquery is not supported", e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("SELECT e.dst, (SELECT COUNT(*) FROM (SELECT x FROM starts ORDER BY x LIMIT 1) s WHERE s.x = e.src) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT x FROM starts ORDER BY x LIMIT 1) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT MAX(s.x) FROM starts s WHERE s.x = e.src ORDER BY 1) AS c FROM edges e")]
    public void ALimitThatDoesNotDependOnTheOuterRow_StillWorks(string sql)
    {
        var q = Compile(EdgesAndStarts, sql);
        q.Table("starts").Insert(4);
        q.Table("starts").Insert(5);
        q.Table("edges").Insert(4, 5);
        q.Step();
        Assert.True(SameRows(q.Current, Batch(sql, [4, 5], [(4, 5)])));
        Assert.Equal(1, q.Current.Count);
    }

    /// <summary>The single-row guard shares the subquery it guards, so each nesting level doubles the paths
    /// to the innermost plan: walked path by path, 30 levels take minutes to resolve.</summary>
    [Theory]
    [InlineData("")]
    [InlineData(" LIMIT 1")]
    public async Task NestedScalarSubqueries_ResolveInTimeLinearInTheirPlan(string limit)
    {
        var sql = "SELECT x FROM starts" + limit;
        for (var depth = 0; depth < 30; depth++)
        {
            sql = $"SELECT ({sql}) + 1 AS x FROM starts{limit}";
        }

        await Task.Run(() => Plan(EdgesAndStarts, sql)).WaitAsync(TimeSpan.FromSeconds(10));
    }

    /// <summary>A derived table's own correlation is not lifted; left in place beside one in the
    /// subquery's WHERE, it reached the compiler.</summary>
    [Theory]
    [InlineData("SELECT e.dst, (SELECT COUNT(*) FROM (SELECT x FROM starts WHERE x = e.src) s WHERE s.x = e.src) AS c FROM edges e")]
    [InlineData("SELECT e.dst FROM edges e WHERE e.dst IN (SELECT s.x FROM (SELECT x FROM starts WHERE x = e.src) s WHERE s.x = e.src)")]
    [InlineData("SELECT e.dst FROM edges e WHERE EXISTS (SELECT s.x FROM (SELECT x FROM starts WHERE x = e.src) s WHERE s.x = e.src)")]
    public void ACorrelationInADerivedTable_IsNotSupported(string sql)
    {
        var e = Assert.Throws<ResolveException>(() => Plan(EdgesAndStarts, sql));
        Assert.Contains("in a derived table of its FROM", e.Message, StringComparison.Ordinal);
    }

    /// <summary>A correlation under any other node the resolver cannot lift it out of is refused by the
    /// resolver too, not by the compiler.</summary>
    [Theory]
    [InlineData("SELECT e.dst, (SELECT MAX(r.n) FROM (SELECT ROW_NUMBER() OVER (ORDER BY s.x) AS n FROM starts s WHERE s.x = e.src) r) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT SUM(s.x) OVER (PARTITION BY s.x) FROM starts s WHERE s.x = e.src) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT LAG(s.x) OVER (PARTITION BY s.x ORDER BY s.x) FROM starts s WHERE s.x = e.src) AS c FROM edges e")]
    [InlineData("SELECT e.dst, (SELECT ROW_NUMBER() OVER (PARTITION BY s.x ORDER BY s.x) FROM starts s WHERE s.x = e.src) AS c FROM edges e")]
    public void ACorrelationUnderAWindow_IsRefusedByTheResolver(string sql) =>
        Assert.Throws<ResolveException>(() => Plan(EdgesAndStarts, sql));

    private static bool SameRows(ZSet<StructuralRow, Z64> a, ZSet<StructuralRow, Z64> b) =>
        a.Count == b.Count && a.All(kv => b.WeightOf(kv.Key).Value == kv.Value.Value);

    /// <summary>The batch oracle's rows for <paramref name="sql"/> over the given tables.</summary>
    private static ZSet<StructuralRow, Z64> Batch(string sql, int[] starts, (int? Src, int Dst)[] edges)
    {
        static ZSet<StructuralRow, Z64> Of(IEnumerable<object?[]> rows) =>
            ZSet.FromEntries(rows.Select(r => (new StructuralRow(SqlTestHelpers.EncodeStrings(r)), new Z64(1))));

        return BatchPlanEvaluator.Evaluate(Plan(EdgesAndStarts, sql), new BatchEvalContext(
            new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal)
            {
                ["starts"] = Of(starts.Select(s => new object?[] { s })),
                ["edges"] = Of(edges.Select(e => new object?[] { e.Src, e.Dst })),
            },
            new Dictionary<CteRef, ZSet<StructuralRow, Z64>>()));
    }
}
