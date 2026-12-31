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
/// Coverage for partitioned / windowed TOP-K — <c>ROW_NUMBER</c> / <c>RANK</c> /
/// <c>DENSE_RANK</c> in the incremental filter pattern
/// <c>… OVER (PARTITION BY p ORDER BY o) &lt;= k</c>. Behavioural tests run on
/// both compiler paths (<c>typed: true</c> = typed-row fast path, <c>false</c> =
/// structural fallback via a non-default codec). The rank value is part of the
/// output only where the query reads it, so most assertions check per-partition <em>membership</em> and
/// multiplicity; row order is unobservable in a Z-set.
/// </summary>
public class PartitionedTopKTests
{
    private static CompiledQuery Compile(string ddl, string query, bool typed)
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        resolver.Resolve(Parser.ParseStatement(ddl));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
        return typed
            ? PlanToCircuit.Compile(plan)
            : PlanToCircuit.Compile(plan, EmittedEqualityCodec.Instance);
    }

    private static void Resolve(string ddl, string query)
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        resolver.Resolve(Parser.ParseStatement(ddl));
        resolver.Resolve(Parser.ParseStatement(query));
    }

    private static long WeightOf(ZSet<StructuralRow, Z64> z, params object?[] row) =>
        z.WeightOf(new StructuralRow(SqlTestHelpers.EncodeStrings(row))).Value;

    private const string Emp = "CREATE TABLE emp (dept INT NOT NULL, sal INT NOT NULL)";

    private static string RowNumber(string order = "sal DESC", int k = 2) =>
        $"SELECT dept, sal FROM (SELECT dept, sal, ROW_NUMBER() OVER " +
        $"(PARTITION BY dept ORDER BY {order}) AS rn FROM emp) s WHERE rn <= {k}";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RowNumber_TopNPerPartition(bool typed)
    {
        var q = Compile(Emp, RowNumber(), typed);
        q.Table("emp").Insert(1, 100);
        q.Table("emp").Insert(1, 90);
        q.Table("emp").Insert(1, 80);
        q.Table("emp").Insert(1, 70);
        q.Table("emp").Insert(2, 50);
        q.Table("emp").Insert(2, 40);
        q.Step();

        // dept 1 keeps its top two salaries; dept 2 has only two rows.
        Assert.Equal(4, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 100));
        Assert.Equal(1, WeightOf(q.Current, 1, 90));
        Assert.Equal(0, WeightOf(q.Current, 1, 80));
        Assert.Equal(1, WeightOf(q.Current, 2, 50));
        Assert.Equal(1, WeightOf(q.Current, 2, 40));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RowNumber_RetractionPromotesWithinPartition(bool typed)
    {
        var q = Compile(Emp, RowNumber(), typed);
        q.Table("emp").Insert(1, 100);
        q.Table("emp").Insert(1, 90);
        q.Table("emp").Insert(1, 80);
        q.Table("emp").Insert(2, 50);
        q.Step();

        Assert.Equal(3, q.Current.Count);

        // Retract dept-1's top salary: 80 is promoted into dept 1's window;
        // dept 2 is untouched.
        q.Table("emp").Delete(1, 100);
        q.Step();

        Assert.Equal(-1, WeightOf(q.Current, 1, 100));
        Assert.Equal(1, WeightOf(q.Current, 1, 80));
        Assert.Equal(0, WeightOf(q.Current, 1, 90)); // already in window
        Assert.Equal(0, WeightOf(q.Current, 2, 50)); // other partition
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RowNumber_StrictLessThan(bool typed)
    {
        // rn < 3  ⇒  limit 2.
        var q = Compile(Emp,
            "SELECT dept, sal FROM (SELECT dept, sal, ROW_NUMBER() OVER " +
            "(PARTITION BY dept ORDER BY sal DESC) AS rn FROM emp) s WHERE rn < 3", typed);
        q.Table("emp").Insert(1, 100);
        q.Table("emp").Insert(1, 90);
        q.Table("emp").Insert(1, 80);
        q.Step();

        Assert.Equal(2, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 100));
        Assert.Equal(1, WeightOf(q.Current, 1, 90));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RowNumber_EqualsOne(bool typed)
    {
        // rn = 1 ⇒ limit 1. Ranks start at 1, so `= 1` is exactly `<= 1`. This is the
        // TPC-DI "latest row per key" spelling (SCD2 current-record selection).
        var q = Compile(Emp,
            "SELECT dept, sal FROM (SELECT dept, sal, ROW_NUMBER() OVER " +
            "(PARTITION BY dept ORDER BY sal DESC) AS rn FROM emp) s WHERE rn = 1", typed);
        q.Table("emp").Insert(1, 100);
        q.Table("emp").Insert(1, 90);
        q.Table("emp").Insert(2, 40);
        q.Step();

        Assert.Equal(2, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 100));
        Assert.Equal(1, WeightOf(q.Current, 2, 40));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RowNumber_ReversedEqualsOne(bool typed)
    {
        var q = Compile(Emp,
            "SELECT dept, sal FROM (SELECT dept, sal, ROW_NUMBER() OVER " +
            "(PARTITION BY dept ORDER BY sal DESC) AS rn FROM emp) s WHERE 1 = rn", typed);
        q.Table("emp").Insert(1, 100);
        q.Table("emp").Insert(1, 90);
        q.Step();

        Assert.Equal(1, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 100));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RowNumber_EqualsKGreaterThanOne_IsTheKthRowAlone(bool typed)
    {
        // `rn = 3` selects the third rank alone. Must not be silently read as `<= 3`.
        var q = Compile(Emp,
            "SELECT dept, sal FROM (SELECT dept, sal, ROW_NUMBER() OVER " +
            "(PARTITION BY dept ORDER BY sal DESC) AS rn FROM emp) s WHERE rn = 3", typed);
        foreach (var sal in new[] { 100, 90, 80, 70 })
        {
            q.Table("emp").Insert(1, sal);
        }

        q.Table("emp").Insert(2, 50);
        q.Step();
        Assert.Equal(1, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 80));

        // The first row leaves: the fourth is now the third.
        q.Table("emp").Delete(1, 100);
        q.Step();
        Assert.Equal(-1, WeightOf(q.Current, 1, 80));
        Assert.Equal(1, WeightOf(q.Current, 1, 70));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void NoFilterOnTheRank_RanksEveryRow(bool typed)
    {
        // #160: refused before, while the same query over a CTE worked.
        foreach (var sql in new[]
        {
            "SELECT * FROM (SELECT dept, RANK() OVER (PARTITION BY dept ORDER BY sal) AS r, sal FROM emp) s",
            "SELECT * FROM (SELECT dept, RANK() OVER (PARTITION BY dept ORDER BY sal) AS r, sal FROM emp) s WHERE r >= 1",
        })
        {
            var q = Compile(Emp, sql, typed);
            q.Table("emp").Insert(1, 10);
            q.Table("emp").Insert(1, 20);
            q.Table("emp").Insert(1, 20);
            q.Table("emp").Insert(1, 30);
            q.Table("emp").Insert(2, 5);
            q.Step();
            Assert.Equal(4, q.Current.Count);
            Assert.Equal(1, WeightOf(q.Current, 1, 1L, 10));
            Assert.Equal(2, WeightOf(q.Current, 1, 2L, 20));
            Assert.Equal(1, WeightOf(q.Current, 1, 4L, 30));
            Assert.Equal(1, WeightOf(q.Current, 2, 1L, 5));
        }
    }

    /// <summary>Tied rows get one number each, whichever filter reads it: the TOP-K breaks ties by the
    /// subquery's columns, and so must the rank of every row (over the source rows, x decides).</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RowNumber_NumbersTiesAlikeWithAndWithoutABound(bool typed)
    {
        const string ddl = "CREATE TABLE t (g INT NOT NULL, v INT NOT NULL, x INT NOT NULL, y INT NOT NULL)";
        const string from = "FROM (SELECT y, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn FROM t) s";
        foreach (var (sql, y) in new[]
        {
            ($"SELECT y {from} WHERE rn <= 1", 8),
            ($"SELECT y {from} WHERE rn = 1", 8),
            ($"SELECT y {from} WHERE rn = 2", 9),
            ($"SELECT y {from} WHERE rn > 1", 9),
        })
        {
            var q = Compile(ddl, sql, typed);
            q.Table("t").Insert(1, 0, 1, 9);
            q.Table("t").Insert(1, 0, 2, 8);
            q.Step();
            Assert.Equal(1, q.Current.Count);
            Assert.Equal(1, WeightOf(q.Current, y));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ASubqueryReadsAnUnboundedRank(bool typed)
    {
        var q = Compile(Emp,
            "SELECT dept, sal FROM (SELECT dept, sal, RANK() OVER (PARTITION BY dept ORDER BY sal) AS r FROM emp) s " +
            "WHERE EXISTS (SELECT 1 FROM emp e WHERE e.dept = s.r)", typed);
        q.Table("emp").Insert(2, 10);
        q.Table("emp").Insert(2, 20);
        q.Table("emp").Insert(3, 30);
        q.Step();
        Assert.Equal(1, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 2, 20));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void SelectStar_IncludesRankColumn(bool typed)
    {
        // #106: the star used to leave the rank out without an error.
        const string inner = "(SELECT g, v, RANK() OVER (PARTITION BY g ORDER BY v) AS r FROM a) q";
        foreach (var sql in new[]
        {
            $"SELECT * FROM {inner} WHERE r <= 1",
            $"SELECT q.* FROM {inner} WHERE r <= 1 AND v > 0",
            "SELECT * FROM (SELECT *, RANK() OVER (PARTITION BY g ORDER BY v) AS r FROM a) q WHERE r <= 1",
            $"SELECT g, v, r FROM {inner} WHERE r <= 1",
        })
        {
            var q = Compile("CREATE TABLE a (g INT, v INT)", sql, typed);
            q.Table("a").Insert(1, 5);
            q.Table("a").Insert(1, 6);
            q.Table("a").Insert(2, 7);
            q.Step();

            Assert.Equal(2, q.Current.Count);
            Assert.Equal(1, WeightOf(q.Current, 1, 5, 1L));
            Assert.Equal(1, WeightOf(q.Current, 2, 7, 1L));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void GlobalPartition_NoPartitionBy_IsPlainTopK(bool typed)
    {
        var q = Compile(Emp,
            "SELECT dept, sal FROM (SELECT dept, sal, ROW_NUMBER() OVER " +
            "(ORDER BY sal DESC) AS rn FROM emp) s WHERE rn <= 2", typed);
        q.Table("emp").Insert(1, 100);
        q.Table("emp").Insert(2, 90);
        q.Table("emp").Insert(1, 80);
        q.Step();

        // A single global partition: the two largest salaries overall.
        Assert.Equal(2, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 100));
        Assert.Equal(1, WeightOf(q.Current, 2, 90));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void PartitionAndOrderOverNonSelectedColumns(bool typed)
    {
        // Neither the PARTITION BY column (dept) nor the ORDER BY column (sal) is
        // in the inner select list — both are carried as hidden columns.
        var ddl = "CREATE TABLE emp (dept INT NOT NULL, sal INT NOT NULL, id INT NOT NULL)";
        var q = Compile(ddl,
            "SELECT id FROM (SELECT id, ROW_NUMBER() OVER " +
            "(PARTITION BY dept ORDER BY sal DESC) AS rn FROM emp) s WHERE rn <= 1", typed);
        q.Table("emp").Insert(1, 100, 11);
        q.Table("emp").Insert(1, 90, 12);
        q.Table("emp").Insert(2, 50, 21);
        q.Step();

        // Per dept, the id of the highest-paid row.
        Assert.Equal(2, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 11));
        Assert.Equal(1, WeightOf(q.Current, 21));
    }

    // ---- RANK / DENSE_RANK tie semantics -------------------------------------

    private const string Tied = "CREATE TABLE t (g INT NOT NULL, v INT NOT NULL, id INT NOT NULL)";

    private static string Ranked(string fn, int k = 2) =>
        $"SELECT g, v, id FROM (SELECT g, v, id, {fn}() OVER " +
        $"(PARTITION BY g ORDER BY v) AS rn FROM t) s WHERE rn <= {k}";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Rank_KeepsWholeTieGroup_RowNumberDoesNot(bool typed)
    {
        // Three distinct rows sharing one ORDER BY key (v = 10).
        void Load(CompiledQuery q)
        {
            q.Table("t").Insert(1, 10, 1);
            q.Table("t").Insert(1, 10, 2);
            q.Table("t").Insert(1, 10, 3);
            q.Step();
        }

        var rn = Compile(Tied, Ranked("ROW_NUMBER"), typed);
        Load(rn);
        Assert.Equal(2, rn.Current.Count); // ROW_NUMBER cuts the tie at the limit.

        var rank = Compile(Tied, Ranked("RANK"), typed);
        Load(rank);
        Assert.Equal(3, rank.Current.Count); // RANK keeps all rank-1 rows.
        Assert.Equal(1, WeightOf(rank.Current, 1, 10, 1));
        Assert.Equal(1, WeightOf(rank.Current, 1, 10, 2));
        Assert.Equal(1, WeightOf(rank.Current, 1, 10, 3));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Rank_SkipsAfterTie_DenseRankDoesNot(bool typed)
    {
        // Keys: 10, 10, 20, 30. RANK(20) = 3 (skips), DENSE_RANK(20) = 2.
        void Load(CompiledQuery q)
        {
            q.Table("t").Insert(1, 10, 1);
            q.Table("t").Insert(1, 10, 2);
            q.Table("t").Insert(1, 20, 3);
            q.Table("t").Insert(1, 30, 4);
            q.Step();
        }

        var rank = Compile(Tied, Ranked("RANK"), typed);
        Load(rank);
        // rank <= 2 keeps only the two v=10 rows (v=20 is rank 3).
        Assert.Equal(2, rank.Current.Count);
        Assert.Equal(1, WeightOf(rank.Current, 1, 10, 1));
        Assert.Equal(1, WeightOf(rank.Current, 1, 10, 2));
        Assert.Equal(0, WeightOf(rank.Current, 1, 20, 3));

        var dense = Compile(Tied, Ranked("DENSE_RANK"), typed);
        Load(dense);
        // dense_rank <= 2 keeps v=10 (dense 1) and v=20 (dense 2).
        Assert.Equal(3, dense.Current.Count);
        Assert.Equal(1, WeightOf(dense.Current, 1, 10, 1));
        Assert.Equal(1, WeightOf(dense.Current, 1, 10, 2));
        Assert.Equal(1, WeightOf(dense.Current, 1, 20, 3));
        Assert.Equal(0, WeightOf(dense.Current, 1, 30, 4));
    }

    // ---- Reject everything outside the supported TOP-K pattern ---------------

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void SelectStar_ScalarSubqueryInTheInnerList_RankKeepsItsPlace(bool typed)
    {
        var q = Compile(Emp,
            "SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY sal DESC) AS rn, " +
            "(SELECT MAX(sal) FROM emp) AS m FROM emp) s WHERE rn <= 2", typed);
        q.Table("emp").Insert(1, 100);
        q.Table("emp").Insert(1, 90);
        q.Table("emp").Insert(1, 80);
        q.Table("emp").Insert(2, 40);
        q.Step();

        Assert.Equal(3, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 100, 1L, 100));
        Assert.Equal(1, WeightOf(q.Current, 1, 90, 2L, 100));
        Assert.Equal(1, WeightOf(q.Current, 2, 40, 1L, 100));
    }

    // The cut is in the plan as resolved, not left to the optimizer: ROW_NUMBER would otherwise give
    // each of the 2^40 copies its own row.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void SelectStar_HeavyRow_IsCutBeforeItIsNumbered(bool typed)
    {
        var q = Compile(Emp,
            "SELECT * FROM (SELECT dept, sal, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY sal) AS rn " +
            "FROM emp) s WHERE rn <= 2 AND sal IN (SELECT sal FROM emp)", typed);
        q.Table("emp").Push([([1, 5], 1L << 40)]);
        q.Step();

        Assert.Equal(2, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 5, 1L));
        Assert.Equal(1, WeightOf(q.Current, 1, 5, 2L));
    }

    // A subquery isn't searched for reads of the rank, so a correlated reference to it needs one outside.
    [Fact]
    public void CorrelatedReferenceToTheRank_NeedsTheRankReadOutsideTheSubquery()
    {
        const string rest = " FROM (SELECT dept, sal, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY sal) AS rn FROM emp) s " +
            "WHERE rn <= 2 AND EXISTS (SELECT 1 FROM emp b WHERE b.dept = s.rn)";
        Assert.Throws<ResolveException>(() => Resolve(Emp, "SELECT dept" + rest));

        var q = Compile(Emp, "SELECT *" + rest, typed: false);
        q.Table("emp").Insert(1, 10);
        q.Table("emp").Insert(1, 20);
        q.Step();
        Assert.Equal(1, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 10, 1L));
    }

    // Reading the rank costs the TOP-K's input none of its rewrites: a WHERE in the ranked subquery
    // still goes below its join.
    [Theory]
    [InlineData("dept, sal")]
    [InlineData("*")]
    public void Optimizer_PushesTheInnerFilterBelowTheJoin(string select)
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(Emp));
        var plan = DbspNet.Sql.Optimizer.PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(
            $"SELECT {select} FROM (SELECT a.dept, a.sal, ROW_NUMBER() OVER (PARTITION BY a.dept ORDER BY a.sal) AS rn " +
            "FROM emp a JOIN emp b ON a.dept = b.dept WHERE b.sal > 5) s WHERE rn <= 2"))).Query);

        var join = plan;
        while (join is not JoinPlan)
        {
            Assert.IsNotType<FilterPlan>(join);
            join = join switch
            {
                ProjectPlan p => p.Input,
                PartitionedRankPlan r => r.Input,
                PartitionedTopKPlan t => t.Input,
                _ => throw new InvalidOperationException(join.GetType().Name),
            };
        }
    }

    [Fact]
    public void Rejects_StarWhereTheRankAliasRepeatsAColumn() =>
        Assert.Throws<ResolveException>(() => Resolve(Emp,
            "SELECT * FROM (SELECT dept, sal, ROW_NUMBER() OVER " +
            "(PARTITION BY dept ORDER BY sal) AS sal FROM emp) s WHERE sal <= 2"));

    [Fact]
    public void Rejects_UnsupportedWindowFunction() =>
        Assert.Throws<ResolveException>(() => Resolve(Emp,
            "SELECT dept, total FROM (SELECT dept, SUM(sal) OVER " +
            "(PARTITION BY dept ORDER BY sal) AS total FROM emp) s WHERE total <= 2"));

    [Fact]
    public void Rejects_WindowWithoutAlias() =>
        Assert.Throws<ResolveException>(() => Resolve(Emp,
            "SELECT dept, sal FROM (SELECT dept, sal, ROW_NUMBER() OVER " +
            "(PARTITION BY dept ORDER BY sal) FROM emp) s WHERE rn <= 2"));

    [Fact]
    public void Rejects_WindowWithoutOrderBy() =>
        Assert.Throws<ResolveException>(() => Resolve(Emp,
            "SELECT dept, sal FROM (SELECT dept, sal, ROW_NUMBER() OVER " +
            "(PARTITION BY dept) AS rn FROM emp) s WHERE rn <= 2"));
}
