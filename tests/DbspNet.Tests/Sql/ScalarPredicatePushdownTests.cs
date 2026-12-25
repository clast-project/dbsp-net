// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using static DbspNet.Tests.Sql.HiddenCountSignTests;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A predicate over scalar subqueries that reads no outer column is evaluated in the subquery
/// (<c>ScalarPredicatePushdown</c>, issue #165), so a scalar that moves without changing the answer re-emits
/// no outer row. The batch evaluator runs the rewritten plan too, so results are compared with a query that
/// is not rewritten: one that reads the scalar as a column of a derived table.
/// </summary>
public class ScalarPredicatePushdownTests
{
    private static readonly HashSet<string> Output = ["v", "w"];

    private const string Count = "(SELECT COUNT(*) FROM i)";
    private const string Max = "(SELECT MAX(i.n) FROM i)";

    // Has no row at all when nothing matches, where an aggregate would have one.
    private const string MaybeEmpty = "(SELECT i.n FROM i WHERE i.k = 7)";
    private const string CorrelatedCount = "(SELECT COUNT(*) FROM i WHERE i.g = o.g)";
    private const string CorrelatedMax = "(SELECT MAX(i.n) FROM i WHERE i.g = o.g)";

    // No row for a group whose HAVING fails, and no empty-set row: EmptyValue is null.
    private const string CorrelatedGrouped = "(SELECT MAX(i.n) FROM i WHERE i.g = o.g GROUP BY i.g)";

    /// <summary>Every predicate form that moves, {0} being the scalar.</summary>
    private static readonly string[] Predicates =
    [
        "{0} > 1",
        "COALESCE({0}, 0) BETWEEN 1 AND 2",
        "NOT ({0} = 2)",
        "{0} IS NULL",
        "{0} IS NOT NULL",
        "{0} IN (1, 3)",
        "{0} NOT IN (1, NULL)",
        "COALESCE({0}, 0) > 0",
        "COALESCE({0}, 5) > 2",
        "COALESCE({0} > 1, TRUE)",
        "({0} > 1) IS NULL",
        "CASE WHEN {0} > 1 THEN FALSE ELSE TRUE END",
        "CASE WHEN {0} > 1 THEN NULL ELSE TRUE END",
        "{0} > 1.5",
        "{0} < CAST('2' AS INT)",
        "{0} > 1 OR TRUE",
    ];

    /// <summary>(query, whether the scalar join carries only booleans).</summary>
    public static TheoryData<string, bool> Pushes => new()
    {
        { $"SELECT id FROM o WHERE {Count} > 0", true },
        { $"SELECT id FROM o WHERE n = 1 AND {Count} > 0 AND g < 5", true },
        { $"SELECT id FROM o WHERE id < 5 OR COALESCE({Max}, 0) BETWEEN 1 AND 3", true },
        { $"SELECT id, {Count} > 0 AS b FROM o", true },
        { $"SELECT id, CASE WHEN {Count} > 0 THEN id ELSE n END AS b FROM o", true },
        { $"SELECT g, COUNT(*) AS c FROM o GROUP BY g HAVING {Count} > 0 AND COUNT(*) > 1", true },
        { $"SELECT g, {Count} > 0 AS b, COUNT(*) AS c FROM o GROUP BY g", true },
        { $"SELECT id FROM o WHERE {Count} > {Max}", true },
        { $"SELECT id FROM o WHERE {MaybeEmpty} < {Count}", true },
        { $"SELECT id FROM o WHERE {MaybeEmpty} > 1", true },
        { $"SELECT id FROM o WHERE {CorrelatedCount} > 0", true },
        { $"SELECT id, {CorrelatedCount} > 0 AS b FROM o", true },
        { $"SELECT id, {CorrelatedGrouped} IS NULL AS b FROM o", true },

        // The predicate, or the scalar itself, reads the outer row.
        { $"SELECT id FROM o WHERE {Count} > n", false },
        { $"SELECT id, {Count} AS b FROM o", false },

        // Over the NULL of an empty subquery the CASE is TRUE, and it can be NULL over a row: only its
        // condition moves.
        { $"SELECT id, CASE WHEN {MaybeEmpty} > 1 THEN NULL ELSE TRUE END AS b FROM o", true },

        // It could raise where nothing raised before: no outer row, or a CASE that skips it.
        { $"SELECT id FROM o WHERE {Count} * 2 > 0", false },
        { $"SELECT id FROM o WHERE 10 / {Count} > 0", false },
        { $"SELECT id FROM o WHERE CAST({Max} AS VARCHAR) > '1'", false },

        // Neither of the two always has a row to join the other to, but each moves alone.
        { $"SELECT id FROM o WHERE {MaybeEmpty} = {MaybeEmpty}", false },
        { $"SELECT id FROM o WHERE {MaybeEmpty} > 1 OR {MaybeEmpty} > 2", true },

        // The scalar is read twice (a simple CASE repeats it), so it is joined anyway.
        { $"SELECT id, CASE COALESCE({Count}, 0) WHEN 1 THEN id WHEN 2 THEN n END AS b FROM o", false },
    };

    private static IEnumerable<LogicalPlan> Nodes(LogicalPlan plan)
    {
        yield return plan;
        foreach (var child in PlanColumnLiveness.Children(plan))
        {
            foreach (var node in Nodes(child))
            {
                yield return node;
            }
        }
    }

    [Theory]
    [MemberData(nameof(Pushes))]
    public void OnlySafePredicatesMove(string query, bool moves)
    {
        var plan = SqlProgram.Resolve([.. Tables, "CREATE VIEW v AS " + query], Output).Views[0].Query;
        var joined = new List<SqlType>();
        foreach (var node in Nodes(plan))
        {
            switch (node)
            {
                // The joins inside a pushed predicate append to a one-column subquery, not to outer rows.
                case ScalarSubqueryJoinPlan s when s.Input.Schema.Count > 1:
                    joined.AddRange(s.Schema.Columns.Skip(s.Input.Schema.Count).Select(c => c.Type));
                    break;
                case CorrelatedScalarSubqueryJoinPlan c:
                    joined.Add(c.Schema.Columns[^1].Type);
                    break;
            }
        }

        Assert.NotEmpty(joined);
        Assert.Equal(moves, joined.All(t => t is SqlBooleanType));
    }

    /// <summary>A desugar that repeats an operand joins the scalar in it once.</summary>
    [Fact]
    public void ARepeatedScalar_IsJoinedOnce()
    {
        var plan = SqlProgram.Resolve(
            [.. Tables, $"CREATE VIEW v AS SELECT id, CASE COALESCE({Count}, 0) WHEN 1 THEN id WHEN 2 THEN n END AS b FROM o"], Output);
        var join = Assert.Single(Nodes(plan.Views[0].Query).OfType<ScalarSubqueryJoinPlan>());
        Assert.Single(join.Subqueries);
    }

    private static readonly (object?[], long)[][] Ticks =
    [
        [],
        [([7, 0, 1], 1)],
        [([7, 0, 1], -1), ([7, 0, 3], 1)],
        [([1, 0, 1], 1), ([2, 1, 2], 1)],
        [([3, 1, 2], 1)],
        [([7, 0, 3], -1)],
        [([1, 0, 1], -1)],
        [([2, 1, 2], -1), ([3, 1, 2], -1)],
        [([7, 1, 2], 1)],
    ];

    // Each query beside its twin that reads the scalars from a derived table.
    public static TheoryData<string, string> Twins
    {
        get
        {
            var data = new TheoryData<string, string>();
            foreach (var scalar in new[] { Count, Max, MaybeEmpty, CorrelatedCount, CorrelatedMax, CorrelatedGrouped })
            {
                string Derived(string columns) => $"(SELECT id, {columns} FROM o) x";
                string Column(string p, string s, int n) => $"({string.Format(null, p, s)}) AS p{n}";
                data.Add(
                    "SELECT id, " + string.Join(", ", Predicates.Select((p, n) => Column(p, scalar, n))) + " FROM o",
                    "SELECT id, " + string.Join(", ", Predicates.Select((p, n) => Column(p, "x.s", n))) + " FROM " + Derived(scalar + " AS s"));
                foreach (var p in new[] { "{0} > 1", "NOT ({0} = 2)", "{0} IS NULL", "COALESCE({0}, 5) > 2" })
                {
                    data.Add(
                        "SELECT id FROM o WHERE id < 300 AND " + string.Format(null, p, scalar),
                        "SELECT id FROM " + Derived(scalar + " AS s") + " WHERE id < 300 AND " + string.Format(null, p, "x.s"));
                }
            }

            // Two scalars, either one empty, and a chain that leaves some scalars joined raw.
            foreach (var p in new[] { "{0} > {1}", "{1} IS NULL AND {0} < 3", "{0} > 1 OR {1} IS NULL", "COALESCE({1}, 9) > {0}" })
            {
                data.Add(
                    $"SELECT id, {Max} AS m, {string.Format(null, p, Count, MaybeEmpty)} AS p, {CorrelatedCount} > 1 AS q, {Count} AS c FROM o",
                    $"SELECT id, x.m, {string.Format(null, p, "x.c", "x.e")} AS p, x.r > 1 AS q, x.c FROM " +
                        $"(SELECT id, {Max} AS m, {Count} AS c, {MaybeEmpty} AS e, {CorrelatedCount} AS r FROM o) x");
            }

            data.Add(
                $"SELECT g, {Max} IS NULL AS b, COUNT(*) AS c FROM o GROUP BY g HAVING {Count} < 3 AND COUNT(*) > g",
                $"SELECT x.g, x.m IS NULL AS b, x.c FROM (SELECT g, COUNT(*) AS c, {Count} AS s, {Max} AS m FROM o GROUP BY g) x WHERE x.s < 3 AND x.c > x.g");
            return data;
        }
    }

    [Theory]
    [MemberData(nameof(Twins))]
    public void MatchesTheQueryThatJoinsTheScalar(string query, string twin)
    {
        string[] program = [.. Tables, "CREATE VIEW v AS " + query, "CREATE VIEW w AS " + twin];
        var plan = SqlProgram.Resolve(program, Output);
        Assert.Equal(plan.Views[1].Query.Schema.Columns.Select(c => c.Type), plan.Views[0].Query.Schema.Columns.Select(c => c.Type));

        var serial = SqlProgram.Compile(program, Output);
        var typed = SqlProgram.Compile(program, Output, options: new CompileOptions { TypeEligibleProgramViews = true });
        Assert.True(SqlProgram.TryCompileParallel(program, Output, 2, out var parallel));
        using (parallel)
        {
            serial.Table("o").Push(Outer());
            typed.Table("o").Push(Outer());
            parallel!.Table("o").Push(Outer());
            foreach (var tick in Ticks)
            {
                serial.Table("i").Push(tick);
                typed.Table("i").Push(tick);
                parallel.Table("i").Push(tick);
                serial.Step();
                typed.Step();
                parallel.Step();
                var expected = Rows(serial.Outputs["w"].CurrentView);
                Assert.Equal(expected, Rows(serial.Outputs["v"].CurrentView));
                Assert.Equal(expected, Rows(typed.Outputs["v"].CurrentView));
                Assert.Equal(expected, Rows(parallel.Outputs["v"].CurrentView));
            }
        }
    }

    /// <summary>A scalar that moves on the same side of its threshold re-emits no outer row; one that crosses
    /// it does.</summary>
    [Theory]
    [InlineData("SELECT id FROM o WHERE " + Count + " > 1")]
    [InlineData("SELECT id, " + Count + " > 1 AS b FROM o")]
    [InlineData("SELECT id FROM o WHERE " + "COALESCE(" + Count + ", 0) BETWEEN 2 AND 100 OR id < 5")]
    [InlineData("SELECT id, " + CorrelatedCount + " > 1 AS b FROM o")]
    [InlineData("SELECT id, " + Count + " > " + Max + " AS b FROM o")]
    [InlineData("SELECT id, COUNT(*) AS c FROM o GROUP BY id HAVING " + Count + " > 1")]
    public void AMoveThatKeepsTheAnswer_ReEmitsNoOuterRows(string query)
    {
        string[] program = [.. Tables, "CREATE VIEW v AS " + query];
        List<(object?[], long)> loaded = [([1, 0, 1], 2), ([1, 1, 1], 2)];
        var serial = SqlProgram.Compile(program, Output);
        Assert.True(SqlProgram.TryCompileParallel(program, Output, 2, out var parallel));
        using (parallel)
        {
            long Tick(List<(object?[], long)> outer, List<(object?[], long)> inner)
            {
                serial.Table("o").Push(outer);
                serial.Table("i").Push(inner);
                parallel!.Table("o").Push(outer);
                parallel.Table("i").Push(inner);
                serial.Step();
                parallel.Step();
                Assert.Equal(Rows(serial.Outputs["v"].CurrentView), Rows(parallel.Outputs["v"].CurrentView));
                return Math.Max(LargestDelta([serial.Circuit]), LargestDelta(parallel.Circuit.Replicas));
            }

            Tick(Outer(), loaded);
            Assert.InRange(Tick([], [([1, 0, 1], 1), ([1, 1, 1], 1)]), 0, 8);
            Assert.InRange(Tick([], [([1, 0, 1], -1)]), 0, 8);
            Assert.True(Tick([], [([1, 0, 1], -2), ([1, 1, 1], -3)]) >= OuterRows / 4, "the stats must see the outer rows go by");
        }
    }

    /// <summary>A predicate that raises over the scalar stays above the join, where no outer row means no
    /// evaluation.</summary>
    [Theory]
    [InlineData("SELECT id FROM o WHERE 10 / " + Count + " > 0")]
    [InlineData("SELECT id FROM o WHERE CASE WHEN id < 0 THEN 10 / " + Count + " > 0 ELSE TRUE END")]
    [InlineData("SELECT id FROM o WHERE " + Max + " > 0 AND CAST(" + Max + " AS DECIMAL(1, 0)) > 0")]
    public void APredicateThatRaises_IsNotEvaluatedWithoutAnOuterRow(string query)
    {
        var p = SqlProgram.Compile([.. Tables, "CREATE VIEW v AS " + query], Output);
        p.Step();
        p.Table("i").Push([([1, 0, 1000], 1)]);
        p.Step();
        Assert.Empty(p.Outputs["v"].CurrentView);
    }

    /// <summary>Data errors that were raised before the predicate moved still are. The projections of the
    /// scalar and the predicate fuse, so a predicate that may skip its scalar would skip the division.</summary>
    [Theory]
    [InlineData("SELECT id, CASE WHEN TRUE THEN TRUE ELSE (SELECT 1 / COUNT(*) FROM i) > 0 END AS b FROM o")]
    [InlineData("SELECT id, COALESCE(TRUE, (SELECT 1 / COUNT(*) FROM i) > 0) AS b FROM o")]
    [InlineData("SELECT id, TRUE OR COALESCE((SELECT 1 / COUNT(*) FROM i), 0) > 0 AS b FROM o")]
    [InlineData("SELECT id, TRY_CAST((SELECT 1 / COUNT(*) FROM i) AS INT) IS NULL AS b FROM o")]
    [InlineData("SELECT id, (SELECT 1 / COUNT(*) FROM i) > 0 AS b FROM o")]
    [InlineData("SELECT id, COALESCE(TRUE, (SELECT x.s FROM (SELECT 1 / COUNT(*) AS s FROM i) x) > 0) AS b FROM o")]
    [InlineData("SELECT id, COALESCE(TRUE, (SELECT x.s FROM (SELECT 1 / COUNT(*) AS s FROM i) x WHERE TRUE) > 0) AS b FROM o")]
    [InlineData("SELECT id, COALESCE(TRUE, (SELECT COALESCE(x.s, 0) FROM (SELECT 1 / COUNT(*) AS s FROM i) x WHERE TRUE) > 0) AS b FROM o")]
    [InlineData("SELECT id, COALESCE(TRUE, (SELECT x.s FROM (SELECT 1 / c.n AS s, c.n FROM (SELECT COUNT(*) AS n FROM i) c) x WHERE x.n < 5) > 0) AS b FROM o")]
    [InlineData("WITH c AS (SELECT 1 / COUNT(*) AS s FROM i) SELECT id, COALESCE(TRUE, (SELECT c.s FROM c) > 0) AS b FROM o")]
    [InlineData("SELECT id, COALESCE(TRUE, (SELECT a.s FROM a) > 0) AS b FROM o")]
    [InlineData("SELECT id, COALESCE(TRUE, (SELECT 1 / COUNT(*) FROM i WHERE i.g = o.g) > 0) AS b FROM o")]
    [InlineData("SELECT id, (SELECT 1 / COUNT(*) FROM i WHERE i.g = o.g) > 0 AS b FROM o")]
    public void AScalarThatRaises_StillRaises(string query)
    {
        foreach (var typed in new[] { false, true })
        {
            var p = SqlProgram.Compile(
                [.. Tables, "CREATE VIEW a AS SELECT 1 / COUNT(*) AS s FROM i", "CREATE VIEW v AS " + query],
                Output,
                options: new CompileOptions { TypeEligibleProgramViews = typed });
            p.Table("o").Push(Outer());
            Assert.ThrowsAny<Exception>(p.Step);
        }
    }

    /// <summary>A predicate over several scalars reads them from a join, which no projection fuses across: each
    /// scalar raises its own error, whether the predicate reads it or not.</summary>
    [Theory]
    [InlineData("COALESCE({0}, 0) >= 0 OR {1} > 0")]
    [InlineData("{1} > 0 OR COALESCE({0}, 0) >= 0")]
    [InlineData("COALESCE({0} >= 0, {1} > 0)")]
    [InlineData("CASE WHEN {0} >= 0 THEN TRUE ELSE {1} > 0 END")]
    [InlineData("COALESCE(TRUE, {0} > {1})")]
    [InlineData("COALESCE(TRUE, {1} > {0})")]
    public void OneOfSeveralScalarsThatRaises_StillRaises(string predicate)
    {
        var query = "SELECT id, " + string.Format(null, predicate, Max, "(SELECT 1 / SUM(i.n) FROM i)") + " AS b FROM o";
        string[] program = [.. Tables, "CREATE VIEW v AS " + query];
        OnlySafePredicatesMove(query, true);
        Assert.True(TypedPlanCompiler.TryCompile(PlanOptimizer.Optimize(SqlProgram.Resolve(program, Output).Views[0].Query), out var typed));
        typed!.Table("o").Push(Outer());
        typed.Table("i").Push([([1, 0, 0], 1)]);
        Assert.ThrowsAny<Exception>(typed.Step);

        var serial = SqlProgram.Compile(program, Output);
        serial.Table("o").Push(Outer());
        serial.Table("i").Push([([1, 0, 0], 1)]);
        Assert.ThrowsAny<Exception>(serial.Step);

        Assert.True(SqlProgram.TryCompileParallel(program, Output, 2, out var parallel));
        using (parallel)
        {
            parallel!.Table("o").Push(Outer());
            parallel.Table("i").Push([([1, 0, 0], 1)]);
            Assert.ThrowsAny<Exception>(parallel.Step);
        }
    }

    /// <summary>As above for a group that has inner rows: the error is in the subquery's own projection.</summary>
    [Fact]
    public void ACorrelatedScalarThatRaisesOverAGroup_StillRaises()
    {
        var p = SqlProgram.Compile(
            [.. Tables, "CREATE VIEW v AS SELECT id, COALESCE(TRUE, (SELECT 1 / SUM(i.n) FROM i WHERE i.g = o.g) > 0) AS b FROM o"], Output);
        p.Table("o").Push(Outer());
        p.Table("i").Push([([1, 0, 0], 1), ([1, 1, 1], 1)]);
        Assert.ThrowsAny<Exception>(p.Step);
    }

    /// <summary>With signed inputs two scalar rows can have weights that cancel once a predicate maps both
    /// to one boolean, and the subquery would look empty.</summary>
    [Fact]
    public void SignedRowsThatCancel_AreNotAnEmptySubquery()
    {
        const string query = "SELECT id, (SELECT i.n FROM i) IS NULL AS b FROM o";
        const string twin = "SELECT id, x.s IS NULL AS b FROM (SELECT id, (SELECT i.n FROM i) AS s FROM o) x";
        SignedInputsMode.Enabled = true;
        try
        {
            var p = SqlProgram.Compile([.. Tables, "CREATE VIEW v AS " + query, "CREATE VIEW w AS " + twin], Output);
            p.Table("o").Push(Outer());
            p.Table("i").Push([([1, 0, 1], 1), ([1, 0, 2], -1)]);
            p.Step();
            Assert.Equal(Rows(p.Outputs["w"].CurrentView), Rows(p.Outputs["v"].CurrentView));

            // An aggregate has one row per group whatever its input's signs, so its predicates still move.
            OnlySafePredicatesMove($"SELECT id FROM o WHERE {Count} > 0", true);
            OnlySafePredicatesMove($"SELECT id FROM o WHERE {CorrelatedCount} > 0", true);
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    /// <summary>The joined boolean is nullable in the subquery too, or the typed compiler has no way to pad
    /// it and the view falls back to the structural one.</summary>
    [Theory]
    [InlineData("SELECT id, (SELECT SUM(i.n) FROM i) IS NULL AS b FROM o")]
    [InlineData("SELECT id FROM o WHERE " + Count + " > 0")]
    public void AViewWithAPushedPredicate_CompilesTyped(string query)
    {
        var plan = SqlProgram.Resolve([.. Tables, "CREATE VIEW v AS " + query], Output).Views[0].Query;
        Assert.True(TypedPlanCompiler.TryCompile(PlanOptimizer.Optimize(plan), out _));
    }
}
