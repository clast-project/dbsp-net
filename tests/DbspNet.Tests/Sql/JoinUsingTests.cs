// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Coverage for <c>JOIN ... USING (c1, …)</c>. USING resolves to an equi-join
/// on the named columns plus a projection that merges each shared column to a
/// single unqualified copy (taken from the preserved side for outer joins).
/// Output order is: merged USING columns, then remaining left, then remaining
/// right.
/// </summary>
public class JoinUsingTests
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

    private static readonly string[] TwoTables =
    [
        "CREATE TABLE a (k INT NOT NULL, x INT NOT NULL)",
        "CREATE TABLE b (k INT NOT NULL, y INT NOT NULL)",
    ];

    [Fact]
    public void InnerUsing_MergesJoinColumn()
    {
        var q = Compile(TwoTables, "SELECT * FROM a JOIN b USING (k)");
        q.Table("a").Insert(1, 10);
        q.Table("a").Insert(2, 20);
        q.Table("b").Insert(1, 100);
        q.Table("b").Insert(3, 300);
        q.Step();

        // Only k=1 matches; output is the merged [k, x, y].
        Assert.Equal(1, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 10, 100));
    }

    [Fact]
    public void Using_MergedColumnReferencedUnqualified()
    {
        // The merged column is unqualified; selecting it by bare name works,
        // and the per-side columns remain reachable.
        var q = Compile(TwoTables, "SELECT k, x, y FROM a JOIN b USING (k)");
        q.Table("a").Insert(5, 50);
        q.Table("b").Insert(5, 500);
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 5, 50, 500));
    }

    [Fact]
    public void LeftJoinUsing_PreservesUnmatchedLeftRow()
    {
        var q = Compile(TwoTables, "SELECT * FROM a LEFT JOIN b USING (k)");
        q.Table("a").Insert(1, 10);
        q.Table("a").Insert(2, 20);
        q.Table("b").Insert(1, 100);
        q.Step();

        Assert.Equal(2, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 10, 100));
        Assert.Equal(1, WeightOf(q.Current, 2, 20, null));   // unmatched: y is NULL
    }

    [Fact]
    public void MultiColumnUsing()
    {
        var q = Compile(
            [
                "CREATE TABLE a (k1 INT NOT NULL, k2 INT NOT NULL, x INT NOT NULL)",
                "CREATE TABLE b (k1 INT NOT NULL, k2 INT NOT NULL, y INT NOT NULL)",
            ],
            "SELECT * FROM a JOIN b USING (k1, k2)");
        q.Table("a").Insert(1, 2, 10);
        q.Table("a").Insert(1, 9, 11);
        q.Table("b").Insert(1, 2, 100);
        q.Step();

        // Merged [k1, k2, x, y] for the (1,2) match only.
        Assert.Equal(1, q.Current.Count);
        Assert.Equal(1, WeightOf(q.Current, 1, 2, 10, 100));
    }

    [Fact]
    public void InnerUsing_SurvivesOptimizer()
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        foreach (var s in TwoTables)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        var plan = ((SelectPlan)resolver.Resolve(
            Parser.ParseStatement("SELECT k, x, y FROM a JOIN b USING (k)"))).Query;
        var q = PlanToCircuit.Compile(PlanOptimizer.Optimize(plan));
        q.Table("a").Insert(1, 10);
        q.Table("b").Insert(1, 100);
        q.Step();

        Assert.Equal(1, WeightOf(q.Current, 1, 10, 100));
    }

    [Fact]
    public void QualifiedStar_IncludesMergedUsingKey()
    {
        // `a.*` must include the merged USING key (attributed to the source
        // side), matching PostgreSQL. Regression for the ivm-bench SCD2 models
        // (`select s1.* … using (symbol)`), which lost the key when it was
        // null-qualified.
        var q = Compile(TwoTables, "SELECT a.* FROM a JOIN b USING (k)");
        q.Table("a").Insert(3, 30);
        q.Table("b").Insert(3, 300);
        q.Step();
        // a.* = (k, x); the merged k survives.
        Assert.Equal(1, WeightOf(q.Current, 3, 30));
    }

    [Fact]
    public void UsingKey_SurvivesCteStar_AndDownstreamBareReference()
    {
        // The exact watches_history → watches shape: a CTE joins USING (k) and
        // projects `cte.*`; a downstream query then selects the bare key.
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        foreach (var s in TwoTables)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        // A view whose body is `SELECT s1.* FROM a s1 JOIN b USING (k)` must
        // expose `k` in its output schema.
        var viewPlan = ((CreateViewPlan)resolver.Resolve(Parser.ParseStatement(
            "CREATE VIEW v AS SELECT s1.* FROM a s1 JOIN b USING (k)"))).Query;
        var names = viewPlan.Schema.Columns.Select(c => c.Name).ToArray();
        Assert.Contains("k", names);   // the merged key reached the view output
        Assert.Contains("x", names);
    }

    [Fact]
    public void Using_UnknownColumn_Throws()
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        foreach (var s in TwoTables)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        Assert.ThrowsAny<Exception>(() =>
            resolver.Resolve(Parser.ParseStatement("SELECT * FROM a JOIN b USING (nope)")));
    }

    private static LogicalPlan Resolve(string query)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var table in new[] { "a (g INT, v INT)", "b (g INT, v INT)", "l (g BIGINT, w INT)", "n (g INT NOT NULL, w INT NOT NULL)", "k (p INT, v INT, q INT, g INT, r INT)" })
        {
            resolver.Resolve(Parser.ParseStatement("CREATE TABLE " + table));
        }

        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
    }

    /// <summary>A table's key is a column of its own only where the merged column is no copy of it (issue #180).</summary>
    [Theory]
    [InlineData("SELECT b.g FROM a FULL JOIN b USING (g) GROUP BY g", "b.g")]
    [InlineData("SELECT a.g FROM a FULL JOIN b USING (g) GROUP BY g", "a.g")]
    [InlineData("SELECT b.g FROM a LEFT JOIN b USING (g) GROUP BY g", "b.g")]
    [InlineData("SELECT g FROM a LEFT JOIN b USING (g) GROUP BY b.g", "g")]
    [InlineData("SELECT * FROM a FULL JOIN (SELECT g FROM b) AS d USING (g) GROUP BY d.g, a.v", "g")]
    [InlineData("SELECT l.g FROM a LEFT JOIN l USING (g) GROUP BY g", "l.g")]
    [InlineData("SELECT a.g FROM a JOIN l USING (g) GROUP BY g", "a.g")]
    public void AnotherColumnThanTheGroupKey_IsRefusedByItsName(string query, string column) =>
        Assert.Equal(
            $"column '{column}' must appear in GROUP BY or in an aggregate",
            Assert.Throws<ResolveException>(() => Resolve(query)).Message);

    [Theory]
    [InlineData("SELECT a.g FROM a LEFT JOIN b USING (g) GROUP BY g")]
    [InlineData("SELECT b.g FROM a RIGHT JOIN b USING (g) GROUP BY g")]
    [InlineData("SELECT a.g, b.g AS bg FROM a JOIN b USING (g) GROUP BY g")]
    [InlineData("SELECT g FROM a JOIN b USING (g) GROUP BY b.g")]
    [InlineData("SELECT l.g FROM a JOIN l USING (g) GROUP BY g")]
    public void ACopyOfTheGroupKey_IsTheGroupKey(string query) => Assert.NotNull(Resolve(query));

    [Theory]
    [InlineData("SELECT z.g FROM a FULL JOIN b USING (g)", "unknown column 'z.g'")]
    [InlineData("SELECT b.h FROM a FULL JOIN b USING (g)", "unknown column 'b.h'")]
    [InlineData("SELECT z.* FROM a FULL JOIN b USING (g)", "unknown table 'z' in SELECT z.*")]
    [InlineData("SELECT 1 AS x FROM a FULL JOIN b USING (g) JOIN n AS b ON b.w = a.v", "duplicate table alias 'b' in FROM clause")]
    [InlineData("SELECT 1 AS x FROM (SELECT g FROM a) AS a FULL JOIN (SELECT g FROM b) AS d USING (g) JOIN n AS d ON d.w = 1", "duplicate table alias 'd' in FROM clause")]
    public void ANameThatIsNotThere_IsRefusedAsBefore(string query, string message) =>
        Assert.Equal(message, Assert.Throws<ResolveException>(() => Resolve(query)).Message);

    /// <summary>The merged column of a FULL JOIN has no name with a table, a table's key has one.</summary>
    [Theory]
    [InlineData("g", "g")]
    [InlineData("b.g", "b.g")]
    [InlineData("a.v", "a.v")]
    public void AnOuterKey_IsRefusedByItsName(string key, string name) =>
        Assert.Equal(
            $"a correlated subquery reads the outer column '{name}' in a window function, which is not supported",
            Assert.Throws<ResolveException>(() => Resolve(
                "SELECT 1 AS x FROM a FULL JOIN b USING (g) WHERE EXISTS "
                + $"(SELECT SUM(y.w) OVER (PARTITION BY {key}) AS s FROM (SELECT v AS w FROM a) AS y)")).Message);

    [Theory]
    [InlineData("a JOIN l", "g BIGINT, ag INTEGER, og BIGINT")]
    [InlineData("a LEFT JOIN l", "g BIGINT, ag INTEGER, og BIGINT")]
    [InlineData("a RIGHT JOIN l", "g BIGINT, ag INTEGER, og BIGINT")]
    [InlineData("a FULL JOIN l", "g BIGINT, ag INTEGER, og BIGINT")]
    [InlineData("a JOIN n", "g INTEGER, ag INTEGER, og INTEGER")]
    [InlineData("a RIGHT JOIN n", "g INTEGER NOT NULL, ag INTEGER, og INTEGER NOT NULL")]
    [InlineData("a LEFT JOIN n", "g INTEGER, ag INTEGER, og INTEGER")]
    [InlineData("a FULL JOIN n", "g INTEGER, ag INTEGER, og INTEGER")]
    public void ATablesKey_HasThatTablesType(string from, string columns)
    {
        var other = from[^1];
        var schema = Resolve($"SELECT g, a.g AS ag, {other}.g AS og FROM {from} USING (g)").Schema;
        Assert.Equal(columns, string.Join(", ", schema.Columns.Select(c => c.Name + " " + c.Type.Display)));
    }

    [Theory]
    [InlineData("SELECT * FROM a FULL JOIN b USING (g)", "g, v, v")]
    [InlineData("SELECT b.* FROM a FULL JOIN b USING (g)", "g, v")]
    [InlineData("SELECT a.*, b.* FROM a JOIN b USING (g)", "g, v, g, v")]
    [InlineData("SELECT *, b.g AS x FROM a FULL JOIN b USING (g)", "g, v, v, x")]
    [InlineData("SELECT *, ROW_NUMBER() OVER (PARTITION BY b.g ORDER BY a.v) AS n FROM a LEFT JOIN b USING (g)", "g, v, v, n")]
    public void AStar_HasTheKeyOnce_AndATablesStarItsOwn(string query, string columns) =>
        Assert.Equal(columns, string.Join(", ", Resolve(query).Schema.Columns.Select(c => c.Name)));

    /// <summary>A table's star has the table's columns in the table's order, wherever the join puts its keys.</summary>
    [Theory]
    [InlineData("SELECT k.* FROM a JOIN k USING (g)")]
    [InlineData("SELECT k.* FROM k JOIN a USING (g)")]
    [InlineData("SELECT k.* FROM a LEFT JOIN k USING (g)")]
    [InlineData("SELECT k.* FROM k FULL JOIN a USING (g)")]
    [InlineData("SELECT k.* FROM k JOIN l USING (g)")]
    [InlineData("SELECT k.* FROM a JOIN k USING (g, v)")]
    [InlineData("SELECT k.* FROM a JOIN k USING (v, g)")]
    [InlineData("SELECT k.* FROM k LEFT JOIN (SELECT CAST(g AS BIGINT) AS g, v FROM a) AS d USING (g, v)")] // one key is k's own, the other the merged
    [InlineData("SELECT k.* FROM k LEFT JOIN (SELECT g, CAST(v AS BIGINT) AS v FROM a) AS d USING (g, v)")]
    [InlineData("SELECT k.* FROM k JOIN n USING (g) LEFT JOIN (SELECT v FROM a) AS d USING (v)")]
    [InlineData("SELECT k.* FROM (SELECT v FROM a) AS d FULL JOIN k USING (v) FULL JOIN n USING (g)")]
    [InlineData("SELECT k.* FROM a JOIN k USING (g) GROUP BY k.p, k.v, k.q, k.g, k.r")]
    [InlineData("SELECT k.* FROM a LEFT JOIN k USING (g, v) GROUP BY k.p, k.v, k.q, k.g, k.r")]
    public void ATablesStar_IsInTheTablesOrder(string query) =>
        Assert.Equal("p, v, q, g, r", string.Join(", ", Resolve(query).Schema.Columns.Select(c => c.Name)));

    /// <summary>A join carries a table's own key only for a statement that reads it: another has the plan it had.</summary>
    [Theory]
    [InlineData("SELECT g, a.v FROM a LEFT JOIN b USING (g)", 3)]
    [InlineData("SELECT * FROM a FULL JOIN b USING (g)", 3)]
    [InlineData("SELECT a.*, b.v AS w FROM a LEFT JOIN b USING (g)", 3)]
    [InlineData("SELECT a.*, b.* FROM a JOIN b USING (g)", 3)]
    [InlineData("SELECT b.g FROM a LEFT JOIN b USING (g)", 4)]
    [InlineData("SELECT b.* FROM a LEFT JOIN b USING (g)", 4)]
    [InlineData("SELECT b.g FROM a FULL JOIN b USING (g)", 4)]
    [InlineData("SELECT a.g, b.g AS h FROM a FULL JOIN b USING (g)", 5)]
    [InlineData("SELECT g, a.v FROM a LEFT JOIN b USING (g) WHERE EXISTS (SELECT 1 FROM n WHERE n.w = b.g)", 4)]
    public void AJoin_CarriesTheKeysThatAreRead(string query, int columns) =>
        Assert.Equal(columns, Assert.Single(MergesOfA(Resolve(query))).Projections.Count);

    [Fact]
    public void AJoin_CarriesNoKeyThatAnEarlierStatementRead()
    {
        var resolver = new Resolver(new Catalog());
        LogicalPlan? plan = null;
        foreach (var sql in new[]
        {
            "CREATE TABLE a (g INT, v INT)", "CREATE TABLE b (g INT, v INT)",
            "SELECT b.g FROM a LEFT JOIN b USING (g)", "SELECT g FROM a LEFT JOIN b USING (g)",
        })
        {
            plan = (resolver.Resolve(Parser.ParseStatement(sql)) as SelectPlan)?.Query;
        }

        Assert.Equal(3, Assert.Single(MergesOfA(plan!)).Projections.Count);
    }

    // The projections that merge the keys of a join of the table a.
    private static List<ProjectPlan> MergesOfA(LogicalPlan plan)
    {
        var joins = new List<ProjectPlan>();
        Collect(plan);
        return joins;

        void Collect(LogicalPlan plan)
        {
            if (plan is ProjectPlan { Input: JoinPlan { Left: ScanPlan { TableName: "a" } } } merged)
            {
                joins.Add(merged);
            }

            foreach (var input in PlanColumnLiveness.Children(plan))
            {
                Collect(input);
            }
        }
    }
}
