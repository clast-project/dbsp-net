// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Coverage for the correlated form of <c>EXISTS (subquery)</c> in WHERE.
/// The resolver lifts EXISTS conjuncts at the top-level AND chain: if the
/// inner subquery has no <see cref="ResolvedCorrelationRef"/>, the existing
/// <c>COALESCE((SELECT COUNT(*) FROM (sq)), 0) &gt; 0</c> desugar runs as
/// before; if it does, <c>DecorrelateSubqueryPlan</c> strips correlation
/// equi-predicates and emits a <see cref="SemiJoinPlan"/> whose EquiKeys
/// cover only the correlation columns (no IN-probe key).
/// </summary>
public class CorrelatedExistsTests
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
    public void Resolver_CorrelatedExists_LiftsToCorrelationOnlySemiJoin()
    {
        var plan = Plan(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL)",
            ],
            "SELECT cust FROM orders WHERE EXISTS (SELECT 1 FROM vips WHERE vips.region = orders.region)");

        // ProjectPlan → SemiJoinPlan(EquiKeys.Count == 1) → Scan(orders).
        // The single equi-key is the correlation: outer.region = inner.region.
        // There is no IN-probe key (unlike correlated IN).
        var project = Assert.IsType<ProjectPlan>(plan);
        var semi = Assert.IsType<SemiJoinPlan>(project.Input);
        Assert.Single(semi.EquiKeys);
        Assert.False(semi.IsAnti);
    }

    [Fact]
    public void Resolver_UncorrelatedExists_StillUsesScalarSubqueryPath()
    {
        // Sanity: the AST move from parser-time desugar to resolver-time
        // desugar didn't change the uncorrelated plan shape — it's still
        // ScalarSubqueryJoinPlan + FilterPlan, no SemiJoinPlan.
        var plan = Plan(
            [
                "CREATE TABLE orders (cust INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL)",
            ],
            "SELECT cust FROM orders WHERE EXISTS (SELECT 1 FROM vips)");

        var project = Assert.IsType<ProjectPlan>(plan);
        // Filter over ScalarSubqueryJoinPlan over Scan — no SemiJoinPlan here.
        var filter = Assert.IsType<FilterPlan>(project.Input);
        Assert.IsType<ScalarSubqueryJoinPlan>(filter.Input);
    }

    [Fact]
    public void Resolver_CorrelatedNotExists_LiftsToAntiSemiJoin()
    {
        var plan = Plan(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL)",
            ],
            "SELECT cust FROM orders WHERE NOT EXISTS (SELECT 1 FROM vips WHERE vips.region = orders.region)");

        var project = Assert.IsType<ProjectPlan>(plan);
        var semi = Assert.IsType<SemiJoinPlan>(project.Input);
        Assert.True(semi.IsAnti);
        Assert.Single(semi.EquiKeys);
    }

    [Fact]
    public void Resolver_NonEquiCorrelation_ComparesTheOuterValuesWithEveryRow()
    {
        var plan = Plan(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL)",
            ],
            "SELECT cust FROM orders WHERE EXISTS (SELECT 1 FROM vips WHERE vips.region > orders.region)");

        var semi = Assert.IsType<SemiJoinPlan>(Assert.IsType<ProjectPlan>(plan).Input);
        Assert.Single(semi.EquiKeys);
        Assert.Contains("Spread=true", PlanFingerprint.Describe(semi.Subquery), StringComparison.Ordinal);
    }

    // ---------- End-to-end ----------

    [Fact]
    public void CorrelatedExists_EmitsOuterRowsThatHaveAMatch()
    {
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL)",
            ],
            "SELECT cust, region FROM orders " +
            "WHERE EXISTS (SELECT 1 FROM vips WHERE vips.region = orders.region)");

        q.Table("orders").Insert(1, 1);
        q.Table("orders").Insert(2, 1);
        q.Table("orders").Insert(3, 2);
        q.Table("vips").Insert(99, 1);  // any VIP in region 1
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 1, 1));
        Assert.Equal(1, WeightOf(q.Current, 2, 1));
        // Region 2 has no VIP — order 3 doesn't pass EXISTS.
        Assert.Equal(2, q.Current.Count);
    }

    [Fact]
    public void CorrelatedExists_RetractsWhenInnerEmptiesItsRegion()
    {
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL)",
            ],
            "SELECT cust, region FROM orders " +
            "WHERE EXISTS (SELECT 1 FROM vips WHERE vips.region = orders.region)");

        q.Table("orders").Insert(1, 1);
        q.Table("vips").Insert(99, 1);
        q.Step();
        Assert.Equal(1, WeightOf(q.Current, 1, 1));

        // Retract the lone VIP in region 1 — the order should retract.
        q.Table("vips").Delete(99, 1);
        q.Step();
        Assert.Equal(-1, WeightOf(q.Current, 1, 1));
    }

    [Fact]
    public void CorrelatedExists_EquivalentToInnerJoinPlusUnion()
    {
        // Semi-join semantics: outer rows that match at least one inner row
        // on the correlation key, deduped. We compare against
        // `outer ⋈ inner ON outer.region = inner.region` followed by
        // UNION-with-self (the dedup proxy SQL surface today gives us).
        var sq = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL)",
            ],
            "SELECT o.cust, o.region FROM orders o " +
            "WHERE EXISTS (SELECT 1 FROM vips v WHERE v.region = o.region)");

        var jq = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL)",
            ],
            "SELECT o.cust, o.region FROM orders o INNER JOIN vips v ON v.region = o.region " +
            "UNION " +
            "SELECT o.cust, o.region FROM orders o INNER JOIN vips v ON v.region = o.region");

        void Tick(Action<CompiledQuery> apply)
        {
            apply(sq); apply(jq);
            sq.Step(); jq.Step();
            Assert.Equal(jq.Current, sq.Current);
        }

        Tick(q => { q.Table("orders").Insert(1, 1); q.Table("vips").Insert(99, 1); });
        Tick(q => { q.Table("orders").Insert(2, 1); q.Table("vips").Insert(98, 1); });
        Tick(q => { q.Table("orders").Insert(3, 2); });
        Tick(q => { q.Table("vips").Insert(97, 2); });
        Tick(q => { q.Table("vips").Delete(99, 1); });
    }

    [Fact]
    public void CorrelatedExists_AndedWithScalarPredicate()
    {
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, region INT NOT NULL, amt INT NOT NULL)",
                "CREATE TABLE vips (vid INT NOT NULL, region INT NOT NULL)",
            ],
            "SELECT cust, amt FROM orders " +
            "WHERE EXISTS (SELECT 1 FROM vips WHERE vips.region = orders.region) " +
            "AND amt > 100");

        q.Table("orders").Insert(1, 1, 200); // same-region VIP, large
        q.Table("orders").Insert(2, 1, 50);  // same-region VIP, small — filtered by amt
        q.Table("orders").Insert(3, 2, 500); // no VIP in region 2 — filtered by EXISTS
        q.Table("vips").Insert(99, 1);
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 1, 200));
        Assert.Equal(1, q.Current.Count);
    }

    // ---------- Regressions for the AST move ----------

    [Fact]
    public void Regression_UncorrelatedExistsInSelect_StillWorks()
    {
        // The parser-time desugar moved to the resolver. SELECT-position
        // EXISTS used to ride directly on the COALESCE shape the parser
        // built; now ResolveExistsAsScalar synthesises the same shape from
        // the cached CountSubquery.
        var q = Compile(
            [
                "CREATE TABLE t (x INT NOT NULL)",
                "CREATE TABLE u (flag INT NOT NULL)",
            ],
            "SELECT x, EXISTS (SELECT 1 FROM u) AS has_u FROM t");

        q.Table("t").Insert(1);
        q.Table("u").Insert(42);
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 1, true));
    }

    [Fact]
    public void Regression_UncorrelatedNotExists_StillWorks()
    {
        var q = Compile(
            [
                "CREATE TABLE t (x INT NOT NULL, name VARCHAR NOT NULL)",
                "CREATE TABLE u (flag INT NOT NULL)",
            ],
            "SELECT name FROM t WHERE NOT EXISTS (SELECT 1 FROM u)");

        q.Table("t").Insert(1, Utf8String.Of("a"));
        q.Table("t").Insert(2, Utf8String.Of("b"));
        q.Step();
        // u is empty → NOT EXISTS = TRUE → all rows pass.
        Assert.Equal(1, WeightOf(q.Current, "a"));
        Assert.Equal(1, WeightOf(q.Current, "b"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ACorrelationKeyUnderATruncatingCast_IsKeyedOnTheCastValue(bool negated)
    {
        // CAST(ts AS DATE) truncates but can't raise. Stripping it to make a key compared the raw
        // timestamp, so an event at 01:00 on the order's day didn't match (a wrong answer); refusing it
        // (#48 review) failed TPC-DI's daily_market_pulse at deploy (the nightly tpcdi-gold, 12-15). The
        // decorrelated subquery projects the cast itself as the key, so the key is the event's day.
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, d DATE NOT NULL)",
                "CREATE TABLE evts (id INT NOT NULL, ts TIMESTAMP NOT NULL)",
            ],
            $"SELECT cust FROM orders WHERE {(negated ? "NOT " : "")}EXISTS (SELECT 1 FROM evts WHERE CAST(evts.ts AS DATE) = orders.d)");

        // An equality like any other: the one join is with the outer rows, none is with the values they have.
        Assert.Single(q.Circuit.Operators, o => o.GetType().Name.StartsWith("BlockedJoinOp", StringComparison.Ordinal));

        const long MicrosPerDay = 86_400_000_000L;
        const long OneAm = 3_600_000_000L;
        q.Table("orders").Insert(1, new Date32(10));
        q.Table("orders").Insert(2, new Date32(11));
        q.Table("orders").Insert(3, new Date32(12));
        q.Table("evts").Insert(7, new Timestamp((10 * MicrosPerDay) + OneAm)); // 01:00 on day 10
        q.Table("evts").Insert(8, new Timestamp((12 * MicrosPerDay) - 1));     // the last moment of day 11
        q.Step();

        // Days 10 and 11 have an event, day 12 has none.
        Assert.Equal(negated ? 0 : 1, WeightOf(q.Current, 1));
        Assert.Equal(negated ? 0 : 1, WeightOf(q.Current, 2));
        Assert.Equal(negated ? 1 : 0, WeightOf(q.Current, 3));

        // Incrementally: an event late on day 12 flips order 3, and deleting day 10's flips order 1.
        q.Table("evts").Insert(9, new Timestamp((12 * MicrosPerDay) + (23 * OneAm)));
        q.Table("evts").Delete(7, new Timestamp((10 * MicrosPerDay) + OneAm));
        q.Step();
        Assert.Equal(negated ? 1 : -1, WeightOf(q.Current, 1));
        Assert.Equal(0, WeightOf(q.Current, 2));
        Assert.Equal(negated ? -1 : 1, WeightOf(q.Current, 3));
    }

    [Fact]
    public void ACorrelationKeyUnderALossyCast_IsKeyedOnTheCastValue()
    {
        // CAST(BIGINT AS REAL), compared at DOUBLE, rounds 16777217 to 16777216 before it widens. Only
        // the comparison's own REAL-to-DOUBLE cast may be stripped; stripping the REAL cast too would key
        // on the BIGINT at DOUBLE and match 16777217.0 instead (#63 review: a guard, not a bug found).
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, d DOUBLE NOT NULL)",
                "CREATE TABLE evts (id INT NOT NULL, b BIGINT NOT NULL)",
            ],
            "SELECT cust FROM orders WHERE EXISTS (SELECT 1 FROM evts WHERE CAST(evts.b AS REAL) = orders.d)");
        q.Table("orders").Insert(1, 16777217.0);
        q.Table("orders").Insert(2, 16777216.0);
        q.Table("evts").Insert(7, 16777217L);
        q.Step();
        Assert.Equal(0, WeightOf(q.Current, 1));
        Assert.Equal(1, WeightOf(q.Current, 2));
    }

    /// <summary>A key of the join on the bare columns is compared at their common type. Where the predicate casts one to
    /// another type, that is no such key, and the values are compared as written.</summary>
    [Fact]
    public void AnOuterCorrelationKeyUnderACast_IsComparedAsWritten()
    {
        string[] ddl =
        [
            "CREATE TABLE orders (cust INT NOT NULL, d DOUBLE NOT NULL)",
            "CREATE TABLE evts (id INT NOT NULL, b BIGINT NOT NULL)",
        ];
        foreach (var (type, matches) in new[] { ("DOUBLE", 0), ("REAL", 1) })
        {
            var q = Compile(ddl, $"SELECT id FROM evts WHERE EXISTS (SELECT 1 FROM orders WHERE CAST(evts.b AS {type}) = orders.d)");
            q.Table("orders").Insert(1, 9007199254740992.0); // 2^53
            q.Table("orders").Insert(2, 16777216.0);         // 2^24
            q.Table("evts").Insert(7, 9007199254740993L);    // 2^53 + 1: both types round it to 2^53
            q.Table("evts").Insert(8, 16777217L);            // 2^24 + 1: only REAL rounds it to 2^24
            q.Step();
            Assert.Equal(1, WeightOf(q.Current, 7));
            Assert.Equal(matches, WeightOf(q.Current, 8));
        }
    }

    private static readonly string[] CastKeyTables =
    [
        "CREATE TABLE orders (cust INT NOT NULL, k INT NOT NULL, d DOUBLE NOT NULL)",
        "CREATE TABLE evts (id INT NOT NULL, s VARCHAR NOT NULL, b BIGINT NOT NULL, m DECIMAL(9,2) NOT NULL)",
    ];

    /// <summary>A cast that can raise (text to a number, a decimal with fewer integer digits than its operand) is no key
    /// of the join on the bare columns, which would skip a malformed row silently (#48 review): it is computed as
    /// written, for the rows the rest of the WHERE leaves.</summary>
    [Theory]
    [InlineData("CAST(evts.s AS INT) = orders.k")]
    [InlineData("CAST(CAST(evts.b AS DECIMAL(38,37)) AS DOUBLE) = orders.d")] // BIGINT 10 overflows (#63 review)
    [InlineData("CAST(CAST(evts.m AS DECIMAL(10,5)) AS DOUBLE) = orders.d")] // 7 integer digits into 5
    public void ACorrelationKeyUnderARaisingCast_IsComputedAsWritten(string predicate)
    {
        CompiledQuery Start(string where)
        {
            var q = Compile(CastKeyTables, $"SELECT cust FROM orders WHERE EXISTS (SELECT 1 FROM evts WHERE {where})");
            q.Table("orders").Insert(1, 7, 7.0);
            q.Table("orders").Insert(2, 8, 8.0);
            q.Table("evts").Insert(1, "7", 7L, new Decimal128(700));
            q.Step();
            Assert.Equal(1, WeightOf(q.Current, 1));
            Assert.Equal(0, WeightOf(q.Current, 2));
            q.Table("evts").Insert(0, "x", 10L, new Decimal128(123_456_700));
            return q;
        }

        Assert.ThrowsAny<Exception>(() => Start(predicate).Step());
        Start("evts.id > 0 AND " + predicate).Step();
    }

    [Theory]
    [InlineData("CAST(CAST(evts.b AS DECIMAL(38,0)) AS DOUBLE) = orders.d")]
    [InlineData("CAST(CAST(evts.m AS DECIMAL(12,5)) AS DOUBLE) = orders.d")]
    public void ACorrelationKeyUnderAWideningCastChain_Decorrelates(string predicate)
    {
        // The same chains with room for every operand value: they can't raise, so they are the key.
        Compile(CastKeyTables, $"SELECT cust FROM orders WHERE EXISTS (SELECT 1 FROM evts WHERE {predicate})");
    }

    [Fact]
    public void ACorrelationKeyCastPastTheColumnsCommonType_IsComparedAtThatType()
    {
        // CAST(o.k AS DOUBLE) = e.r compares a BIGINT and a REAL at DOUBLE; a bare-column key would
        // compare at the columns' common type, REAL, so 16777217 and REAL 16777216 would match (#48 review).
        var ddl = new[]
        {
            "CREATE TABLE o (k BIGINT NOT NULL)",
            "CREATE TABLE e (r REAL NOT NULL)",
        };
        var cast = Compile(ddl, "SELECT k FROM o WHERE EXISTS (SELECT 1 FROM e WHERE CAST(o.k AS DOUBLE) = e.r)");
        cast.Table("o").Insert(16_777_216L);
        cast.Table("o").Insert(16_777_217L);
        cast.Table("e").Insert(16_777_216f);
        cast.Step();
        Assert.Equal(1, WeightOf(cast.Current, 16_777_216L));
        Assert.Equal(0, WeightOf(cast.Current, 16_777_217L));

        // The resolver's own widening (to the common type) still decorrelates.
        var q = Compile(ddl, "SELECT k FROM o WHERE EXISTS (SELECT 1 FROM e WHERE o.k = e.r)");
        q.Table("o").Insert(16_777_216L);
        q.Table("e").Insert(16_777_216f);
        q.Step();
        Assert.Equal(1, WeightOf(q.Current, 16_777_216L));
    }

    [Fact]
    public void CorrelationKeysOfDifferentTypes_MatchOnTheCommonType()
    {
        // DATE outer column = TIMESTAMP inner column: the comparison happens at the
        // common type (TIMESTAMP), so the outer key must be cast too, or a Date32 key
        // tuple never equals the inner side's Timestamp tuple.
        var q = Compile(
            [
                "CREATE TABLE orders (cust INT NOT NULL, d DATE NOT NULL)",
                "CREATE TABLE evts (id INT NOT NULL, ts TIMESTAMP NOT NULL)",
            ],
            "SELECT cust FROM orders WHERE EXISTS (SELECT 1 FROM evts WHERE evts.ts = orders.d)");

        const long MicrosPerDay = 86_400_000_000L;
        q.Table("orders").Insert(1, new Date32(10));
        q.Table("orders").Insert(2, new Date32(11));
        q.Table("evts").Insert(7, new Timestamp(10 * MicrosPerDay));
        q.Table("evts").Insert(8, new Timestamp((11 * MicrosPerDay) + 1));
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 1));
        Assert.Equal(1, q.Current.Count);
    }
}
