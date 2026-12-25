// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Coverage for <c>x NOT IN (subquery)</c> with nullable probe or
/// nullable subquery column. SQL three-valued logic drops the row
/// when either <c>x</c> is NULL or any value in the subquery (per
/// correlation group, when correlated) is NULL. The resolver layers
/// a hidden status column (does the correlation group have rows, does it
/// have NULLs) and filters on it before the anti-semi-join; see
/// <see cref="SubqueryStatusTests"/>.
/// </summary>
public class NullableNotInTests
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

    private static long WeightOf(ZSet<StructuralRow, Z64> z, params object?[] row) =>
        z.WeightOf(new StructuralRow(SqlTestHelpers.EncodeStrings(row))).Value;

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

    // ---------- SELECT * does not see the hidden counts ----------

    private static readonly string[] StarTables =
    [
        "CREATE TABLE t (x INT, y INT NOT NULL)",
        "CREATE TABLE s (k INT NOT NULL, z INT)",
    ];

    /// <summary>
    /// The status a nullable NOT IN layers is the filter's own: SELECT * has the table's
    /// columns only (it also listed the hidden column, a column of the view's output).
    /// </summary>
    [Theory]
    [InlineData("SELECT * FROM t WHERE x NOT IN (SELECT z FROM s)", 2)]
    [InlineData("SELECT * FROM t WHERE x NOT IN (SELECT z FROM s WHERE s.k = t.y)", 2)]
    [InlineData("SELECT * FROM (SELECT * FROM t WHERE x NOT IN (SELECT z FROM s)) AS q", 2)]
    [InlineData("SELECT * FROM t WHERE x NOT IN (SELECT z FROM s) AND y NOT IN (SELECT k FROM s)", 2)]
    [InlineData("SELECT * FROM t WHERE x NOT IN (SELECT z FROM s) GROUP BY x, y", 2)]
    [InlineData("SELECT * FROM t WHERE x NOT IN (SELECT z FROM s WHERE s.k = t.y) GROUP BY x, y", 2)]
    [InlineData("SELECT *, COUNT(*) AS n FROM t WHERE x NOT IN (SELECT z FROM s) GROUP BY x, y", 3)]
    [InlineData("SELECT *, x IN (SELECT z FROM s) AS f FROM t", 3)]
    [InlineData("SELECT *, x NOT IN (SELECT z FROM s) AS f FROM t", 3)]
    [InlineData("SELECT *, EXISTS (SELECT 1 FROM s WHERE s.k = t.y) AS f FROM t", 3)]
    public void SelectStar_HasNoHiddenCountColumn(string query, int columns)
    {
        var schema = Plan(StarTables, query).Schema;
        Assert.Equal(columns, schema.Count);
        Assert.DoesNotContain(schema.Columns, c => c.Name.StartsWith('$'));
    }

    [Fact]
    public void SelectStar_NotIn_RowsHaveTheTablesColumns()
    {
        var q = Compile(StarTables, "SELECT * FROM t WHERE x NOT IN (SELECT z FROM s)");
        q.Table("t").Insert(1, 10);
        q.Table("t").Insert(2, 20);
        q.Table("s").Insert(5, 2);
        q.Step();
        Assert.Equal(1, WeightOf(q.Current, 1, 10));
        Assert.Equal(1, q.Current.Count);

        // A NULL in the subquery: NOT IN is unknown for every row without a match.
        q.Table("s").Insert(6, null);
        q.Step();
        Assert.Equal(-1, WeightOf(q.Current, 1, 10));
        Assert.Equal(1, q.Current.Count);
    }

    /// <summary>
    /// With a GROUP BY the star is expanded separately (<c>ExpandStarsForGrouping</c>): a hidden count
    /// there is a column outside the GROUP BY, so the query was refused.
    /// </summary>
    [Fact]
    public void GroupedSelectStar_NotIn_RowsHaveTheTablesColumns()
    {
        var q = Compile(
            StarTables, "SELECT *, COUNT(*) AS n FROM t WHERE x NOT IN (SELECT z FROM s) GROUP BY x, y");
        q.Table("t").Insert(1, 10);
        q.Table("t").Insert(1, 10);
        q.Table("t").Insert(2, 20);
        q.Table("s").Insert(5, 2);
        q.Step();
        Assert.Equal(1, WeightOf(q.Current, 1, 10, 2L));
        Assert.Equal(1, q.Current.Count);

        // A NULL in the subquery: NOT IN is unknown for every row without a match.
        q.Table("s").Insert(6, null);
        q.Step();
        Assert.Equal(-1, WeightOf(q.Current, 1, 10, 2L));
        Assert.Equal(1, q.Current.Count);
    }

    // ---------- Uncorrelated NOT IN with nullable operands ----------

    [Fact]
    public void Uncorrelated_NullProbe_PassesOnlyAnEmptySubquery()
    {
        // x NOT IN (empty) is TRUE for every x, NULL included (SQL, Calcite,
        // Feldera, DuckDB): no comparison is made, so none is unknown. Found by
        // the DuckDB reference oracle; this test asserted the old drop.
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL)",
            ],
            "SELECT cust, amt FROM orders WHERE cust NOT IN (SELECT vid FROM vips)");

        q.Table("orders").Insert(1, 100);
        q.Table("orders").Insert(null, 50);
        q.Step();

        // cust=1 and cust=NULL both pass. Once the subquery has a row, the
        // NULL probe's predicate is NULL and it drops.
        Assert.Equal(1, WeightOf(q.Current, 1, 100));
        Assert.Equal(1, WeightOf(q.Current, null, 50));
        Assert.Equal(2, q.Current.Count);

        q.Table("vips").Insert(7);
        q.Step();
        Assert.Equal(-1, WeightOf(q.Current, null, 50));
        Assert.Equal(1, q.Current.Count);
    }

    [Fact]
    public void Uncorrelated_NullInSubquery_DropsAllNonMatched()
    {
        // sq has a NULL → predicate is NULL for any non-matched probe.
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT)",
            ],
            "SELECT cust, amt FROM orders WHERE cust NOT IN (SELECT vid FROM vips)");

        q.Table("orders").Insert(1, 100);
        q.Table("orders").Insert(2, 50);
        q.Table("vips").Insert(3);   // not matching either order
        q.Table("vips").Insert((object?)null); // the load-bearing NULL
        q.Step();

        // 1 and 2 are non-matched but sq has NULL → both drop.
        Assert.True(q.Current.IsEmpty);
    }

    [Fact]
    public void Uncorrelated_RemovingLoneNull_UnDropsRows()
    {
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT)",
            ],
            "SELECT cust, amt FROM orders WHERE cust NOT IN (SELECT vid FROM vips)");

        q.Table("orders").Insert(1, 100);
        q.Table("vips").Insert((object?)null);
        q.Step();
        Assert.True(q.Current.IsEmpty);

        // Retract the NULL — order re-emerges.
        q.Table("vips").Delete((object?)null);
        q.Step();
        Assert.Equal(1, WeightOf(q.Current, 1, 100));
    }

    [Fact]
    public void Uncorrelated_NullableButNoRuntimeNulls_MatchesNotNullPath()
    {
        // Both columns are typed nullable but no actual NULLs at runtime.
        // Output should match the NOT NULL version row-for-row.
        var nullable = Compile(
            [
                "CREATE TABLE orders (cust INT, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT)",
            ],
            "SELECT cust, amt FROM orders WHERE cust NOT IN (SELECT vid FROM vips)");

        var notnull = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL)",
            ],
            "SELECT cust, amt FROM orders WHERE cust NOT IN (SELECT vid FROM vips)");

        void Tick(Action<CompiledQuery> apply)
        {
            apply(nullable); apply(notnull);
            nullable.Step(); notnull.Step();
            Assert.Equal(notnull.Current, nullable.Current);
        }

        Tick(q => { q.Table("orders").Insert(1, 100); q.Table("orders").Insert(2, 50); });
        Tick(q => { q.Table("vips").Insert(1); });
        Tick(q => { q.Table("orders").Insert(3, 25); });
    }

    // ---------- Correlated NOT IN with nullable operands ----------

    [Fact]
    public void Correlated_NullInOneRegion_DropsOnlyThatRegionsOrders()
    {
        // SQL 3VL is per-correlation-group: a NULL in region A's vips drops
        // region A's orders but leaves region B's orders intact.
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT, region INT NOT NULL)",
            ],
            "SELECT cust, region, amt FROM orders " +
            "WHERE cust NOT IN (SELECT vid FROM vips WHERE vips.region = orders.region)");

        q.Table("orders").Insert(1, 1, 100);  // region 1 cust 1
        q.Table("orders").Insert(2, 2, 50);   // region 2 cust 2
        q.Table("vips").Insert(99, 1);        // region 1: a non-matching vip
        q.Table("vips").Insert(null, 1);      // region 1: a NULL — drops cust 1
        q.Table("vips").Insert(7, 2);         // region 2: vip 7 (cust 2 ≠ 7) — no NULL → passes
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 2, 2, 50));
        Assert.Equal(1, q.Current.Count);
    }

    [Fact]
    public void Correlated_EmptyCorrelationGroup_PassesOuter()
    {
        // No inner rows for an outer row's correlation group → the LEFT JOIN
        // for the status returns NULL, the predicate accepts a NULL status, and
        // the anti-semi-join trivially admits the row (no match).
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT, region INT NOT NULL)",
            ],
            "SELECT cust, region FROM orders " +
            "WHERE cust NOT IN (SELECT vid FROM vips WHERE vips.region = orders.region)");

        q.Table("orders").Insert(1, 1);
        q.Table("orders").Insert(2, 2);
        // Only insert vips for region 2; region 1 has no inner rows at all.
        q.Table("vips").Insert(99, 2);
        q.Step();

        // Both orders pass: region 1 has no matching vips at all; region 2
        // has a non-matching vip.
        Assert.Equal(1, WeightOf(q.Current, 1, 1));
        Assert.Equal(1, WeightOf(q.Current, 2, 2));
        Assert.Equal(2, q.Current.Count);
    }
}
