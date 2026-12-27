// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Sql;

/// <summary>
/// <c>GROUP BY n</c>, n an integer literal, groups by the n-th item of the select list, as in
/// PostgreSQL and Calcite (so Feldera), counted after a star is expanded. It grouped by the constant
/// n: <c>SELECT k, COUNT(*) FROM t GROUP BY 1</c> was refused (k not grouped), and a select list of
/// aggregates only got one group.
/// </summary>
public class GroupByPositionTests
{
    private static readonly string[] Ddl = ["CREATE TABLE t (k INT NOT NULL, v INT NOT NULL, s VARCHAR)"];

    /// <summary>Where a query runs: the serial query paths, the parallel queries and the programs.</summary>
    public enum StepPath
    {
        TypedLinear,
        TypedTrace,
        Structural,
        ParallelTyped,
        ParallelStructural,
        Program,
        ParallelProgram,
    }

    /// <summary>Each query with positions, and the same query with the keys written out.</summary>
    private static readonly (string Positions, string Written)[] Queries =
    [
        ("SELECT k, COUNT(*) AS c, SUM(v) AS sv FROM t GROUP BY 1",
            "SELECT k, COUNT(*) AS c, SUM(v) AS sv FROM t GROUP BY k"),
        ("SELECT v % 3 AS m, k, MIN(v) AS lo FROM t GROUP BY 2, 1",
            "SELECT v % 3 AS m, k, MIN(v) AS lo FROM t GROUP BY k, v % 3"),
        ("SELECT s, k + 1 AS k1, COUNT(*) AS c FROM t GROUP BY 1, 2 HAVING COUNT(*) > 1",
            "SELECT s, k + 1 AS k1, COUNT(*) AS c FROM t GROUP BY s, k + 1 HAVING COUNT(*) > 1"),
        ("SELECT * FROM t GROUP BY 3, 1, 2",
            "SELECT * FROM t GROUP BY s, k, v"),
    ];

    public static TheoryData<StepPath, int> Cases()
    {
        var data = new TheoryData<StepPath, int>();
        for (var q = 0; q < Queries.Length; q++)
        {
            foreach (var path in Enum.GetValues<StepPath>())
            {
                data.Add(path, q);
            }
        }

        return data;
    }

    /// <summary>A query with positions gives the rows of the same query with its keys written out, step
    /// by step as rows come and go, on every path.</summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public void APosition_GroupsByTheSelectItem_OnEveryPath(StepPath path, int query)
    {
        var (positions, written) = Queries[query];
        using var actual = Open(positions, path);
        using var expected = Open(written, path);
        object?[][][] steps =
        [
            [[1, 10, "a"], [1, 13, "a"], [2, 20, "b"], [2, 23, null], [2, 26, null]],
            [[3, 30, "a"], [1, 16, "a"]],
        ];
        object?[][] deletes = [[2, 26, null], [1, 10, "a"]];

        foreach (var step in steps)
        {
            actual.Push(step, 1);
            expected.Push(step, 1);
            actual.Step();
            expected.Step();
            Assert.NotEmpty(expected.View);
            Assert.Equal(expected.View, actual.View);
        }

        actual.Push(deletes, -1);
        expected.Push(deletes, -1);
        actual.Step();
        expected.Step();
        Assert.Equal(expected.View, actual.View);
    }

    /// <summary>Each query whose position names an item with a subquery, and the same query without the position.
    /// An item that reads no column, or only column keys, is the same for every row of a group, so the position stays
    /// the constant n: the other query has a constant key. One that reads another column is a key, evaluated for each
    /// row: the other query groups a derived table by it.</summary>
    private static readonly (string Positions, string Other)[] SubqueryQueries =
    [
        ("SELECT (SELECT MAX(k) FROM t) AS m, COUNT(*) AS c FROM t GROUP BY 1",
            "SELECT (SELECT MAX(k) FROM t) AS m, COUNT(*) AS c FROM t GROUP BY 'x'"),
        ("SELECT EXISTS (SELECT 1 FROM t WHERE v > 25) AS e, COUNT(*) AS c FROM t GROUP BY 1",
            "SELECT EXISTS (SELECT 1 FROM t WHERE v > 25) AS e, COUNT(*) AS c FROM t GROUP BY 'x'"),
        ("SELECT k, (SELECT MAX(k) FROM t) AS m, COUNT(*) AS c FROM t GROUP BY k, 2",
            "SELECT k, (SELECT MAX(k) FROM t) AS m, COUNT(*) AS c FROM t GROUP BY k, 'x'"),
        ("SELECT k, (SELECT MAX(u.v) FROM t AS u WHERE u.k = t.k) AS m, COUNT(*) AS c FROM t GROUP BY 1, 2",
            "SELECT k, (SELECT MAX(u.v) FROM t AS u WHERE u.k = t.k) AS m, COUNT(*) AS c FROM t GROUP BY k, 'x'"),
        ("SELECT k, k IN (SELECT u.k FROM t AS u WHERE u.v > 21) AS i, COUNT(*) AS c FROM t GROUP BY 1, 2",
            "SELECT k, k IN (SELECT u.k FROM t AS u WHERE u.v > 21) AS i, COUNT(*) AS c FROM t GROUP BY k, 'x'"),
        // The key is not the first column of t, but it is of the groups.
        ("SELECT v, (SELECT MAX(u.k) FROM t AS u WHERE u.v = t.v) AS m, COUNT(*) AS c FROM t GROUP BY 1, 2",
            "SELECT v, (SELECT MAX(u.k) FROM t AS u WHERE u.v = t.v) AS m, COUNT(*) AS c FROM t GROUP BY v, 'x'"),
        // k is ambiguous in the FROM, but the select list reads the groups, where one key has that name.
        ("SELECT t.k, (SELECT MAX(d.x) FROM (SELECT k AS w, v AS x FROM t) AS d WHERE d.w = k) AS m, COUNT(*) AS c FROM t JOIN t AS r ON t.v = r.v GROUP BY t.k, 2",
            "SELECT t.k, (SELECT MAX(d.x) FROM (SELECT k AS w, v AS x FROM t) AS d WHERE d.w = t.k) AS m, COUNT(*) AS c FROM t JOIN t AS r ON t.v = r.v GROUP BY t.k, 'x'"),
        ("SELECT (SELECT MAX(u.v) FROM t AS u WHERE u.k = t.k) AS m, COUNT(*) AS c FROM t GROUP BY 1",
            "SELECT m, COUNT(*) AS c FROM (SELECT (SELECT MAX(u.v) FROM t AS u WHERE u.k = t.k) AS m FROM t) AS d GROUP BY m"),
        ("SELECT k + (SELECT MAX(k) FROM t) AS m, COUNT(*) AS c FROM t GROUP BY 1",
            "SELECT m, COUNT(*) AS c FROM (SELECT k + (SELECT MAX(k) FROM t) AS m FROM t) AS d GROUP BY m"),
        ("SELECT k, EXISTS (SELECT 1 FROM t AS u WHERE u.k = t.k AND u.s = t.s) AS e, COUNT(*) AS c FROM t GROUP BY 1, 2",
            "SELECT k, e, COUNT(*) AS c FROM (SELECT k, EXISTS (SELECT 1 FROM t AS u WHERE u.k = t.k AND u.s = t.s) AS e FROM t) AS d GROUP BY k, e"),
        ("SELECT k, s IN (SELECT u.s FROM t AS u) AS i, COUNT(*) AS c FROM t GROUP BY k, 2",
            "SELECT k, i, COUNT(*) AS c FROM (SELECT k, s IN (SELECT u.s FROM t AS u) AS i FROM t) AS d GROUP BY k, i"),
    ];

    public static TheoryData<StepPath, int> SubqueryCases()
    {
        var data = new TheoryData<StepPath, int>();
        for (var q = 0; q < SubqueryQueries.Length; q++)
        {
            foreach (var path in Enum.GetValues<StepPath>())
            {
                data.Add(path, q);
            }
        }

        return data;
    }

    /// <summary>A position that names an item with a subquery gives the rows of the same query without
    /// it, step by step as rows come and go and the subqueries' values change, down to no row
    /// over an empty table (a GROUP BY without keys would give one), on every path. The typed parallel
    /// compile takes no subquery: there both queries are refused alike, and a caller takes another path.</summary>
    [Theory]
    [MemberData(nameof(SubqueryCases))]
    public void APositionOfASubquery_GroupsAsTheItemWould_OnEveryPath(StepPath path, int query)
    {
        var (positions, other) = SubqueryQueries[query];
        if (path is StepPath.ParallelTyped)
        {
            Assert.False(CompilesInParallel(other, path));
            Assert.False(CompilesInParallel(positions, path));
            return;
        }

        using var actual = Open(positions, path);
        using var expected = Open(other, path);
        (object?[][] Rows, long Weight)[] steps =
        [
            ([[1, 10, "a"], [1, 13, "a"], [2, 20, "b"], [2, 23, null]], 1),
            ([[3, 30, "a"], [1, 16, "a"]], 1),
            ([[3, 30, "a"], [1, 10, "a"]], -1),
            ([[1, 13, "a"], [2, 20, "b"], [2, 23, null], [1, 16, "a"]], -1),
        ];

        for (var i = 0; i < steps.Length; i++)
        {
            actual.Push(steps[i].Rows, steps[i].Weight);
            expected.Push(steps[i].Rows, steps[i].Weight);
            actual.Step();
            expected.Step();
            Assert.Equal(expected.View, actual.View);
            if (i < steps.Length - 1)
            {
                Assert.NotEmpty(actual.View);
            }
        }

        Assert.Empty(actual.View);
    }

    /// <summary>The constant is kept where it can be: the subquery is evaluated for each group, above the
    /// aggregation, so that a change of its value does not move every row to another group.</summary>
    [Theory]
    [InlineData("SELECT (SELECT MAX(k) FROM t) AS m, COUNT(*) AS c FROM t GROUP BY 1", false)]
    [InlineData("SELECT k, (SELECT MAX(u.v) FROM t AS u WHERE u.k = t.k) AS m, COUNT(*) AS c FROM t GROUP BY 1, 2", false)]
    [InlineData("SELECT (SELECT MAX(u.v) FROM t AS u WHERE u.k = t.k) AS m, COUNT(*) AS c FROM t GROUP BY 1", true)]
    public void APositionOfASubquery_IsAKeyOnlyWhereTheItemReadsAnotherColumn(string query, bool perRow)
    {
        var plan = Plan(query);
        while (plan is ProjectPlan or ScalarSubqueryJoinPlan or CorrelatedScalarSubqueryJoinPlan)
        {
            plan = plan switch
            {
                ProjectPlan p => p.Input,
                ScalarSubqueryJoinPlan s => s.Input,
                CorrelatedScalarSubqueryJoinPlan c => c.Input,
                _ => plan,
            };
        }

        Assert.Equal(perRow, Assert.IsType<AggregatePlan>(plan).Input is CorrelatedScalarSubqueryJoinPlan);
    }

    [Fact]
    public void APosition_NamesTheItem_NotTheConstant()
    {
        var plan = Assert.IsType<ProjectPlan>(Plan("SELECT k, COUNT(*) AS c FROM t GROUP BY 1"));
        var aggregate = Assert.IsType<AggregatePlan>(plan.Input);
        var key = Assert.Single(aggregate.GroupKeys);
        Assert.Equal(0, Assert.IsType<ResolvedColumn>(key).Index);
        Assert.Equal(["k", "c"], Enumerable.Range(0, plan.Schema.Count).Select(i => plan.Schema[i].Name));
    }

    [Theory]
    [InlineData("SELECT k, COUNT(*) AS c FROM t GROUP BY 0", "GROUP BY position 0 is out of range (1..2)")]
    [InlineData("SELECT k, COUNT(*) AS c FROM t GROUP BY 3", "GROUP BY position 3 is out of range (1..2)")]
    [InlineData("SELECT * FROM t GROUP BY 4", "GROUP BY position 4 is out of range (1..3)")]
    [InlineData("SELECT k, COUNT(*) AS c FROM t GROUP BY 2", "aggregate functions are not allowed in a GROUP BY key")]
    [InlineData("SELECT COUNT(*) AS c FROM t GROUP BY 1", "aggregate functions are not allowed in a GROUP BY key")]
    public void APosition_OutsideTheSelectList_OrOfAnAggregate_IsRefused(string query, string message)
    {
        var e = Assert.Throws<ResolveException>(() => Plan(query));
        Assert.Contains(message, e.Message, StringComparison.Ordinal);
    }

    private static LogicalPlan Plan(string query)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var s in Ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
    }

    /// <summary>Whether a parallel path compiles the query (else a caller falls back to the serial one).</summary>
    private static bool CompilesInParallel(string query, StepPath path)
    {
        IDisposable? compiled;
        bool ok;
        switch (path)
        {
            case StepPath.ParallelTyped:
                {
                    ok = TypedPlanCompiler.TryCompileParallel(Plan(query), 2, out var q);
                    compiled = q;
                    break;
                }

            case StepPath.ParallelStructural:
                {
                    ok = PlanToCircuit.TryCompileParallel(Plan(query), 2, out var q);
                    compiled = q;
                    break;
                }

            default:
                {
                    ok = SqlProgram.TryCompileParallel(
                        [.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" }, 2, out var p);
                    compiled = p;
                    break;
                }
        }

        compiled?.Dispose();
        return ok;
    }

    private static Run Open(string query, StepPath path)
    {
        switch (path)
        {
            case StepPath.TypedLinear or StepPath.TypedTrace or StepPath.Structural:
                {
                    var prior = LinearAggregateMode.Enabled;
                    LinearAggregateMode.Enabled = path == StepPath.TypedLinear;
                    try
                    {
                        var q = PlanToCircuit.Compile(Plan(query), options: new CompileOptions { ShareArrangements = path == StepPath.Structural });
                        return new Run(
                            (row, w) => (w > 0 ? (Action<object?[]>)q.Table("t").Insert : q.Table("t").Delete)(row),
                            q.Step,
                            () => q.Current.Select(e => (e.Key.ToArray(), e.Value.Value)),
                            Delta: true,
                            Owner: null);
                    }
                    finally
                    {
                        LinearAggregateMode.Enabled = prior;
                    }
                }

            case StepPath.ParallelTyped:
                {
                    Assert.True(TypedPlanCompiler.TryCompileParallel(Plan(query), 2, out var compiled));
                    var q = compiled!;
                    return new Run(
                        (row, w) => (w > 0 ? (Action<object?[]>)q.Table("t").Insert : q.Table("t").Delete)(row),
                        q.Step,
                        () => q.Current.Select(e => (e.Values, e.Weight)),
                        Delta: true,
                        Owner: q);
                }

            case StepPath.ParallelStructural:
                {
                    Assert.True(PlanToCircuit.TryCompileParallel(Plan(query), 2, out var compiled));
                    var q = compiled!;
                    return new Run(
                        (row, w) => (w > 0 ? (Action<object?[]>)q.Table("t").Insert : q.Table("t").Delete)(row),
                        q.Step,
                        () => q.Current.Select(e => (e.Key.ToArray(), e.Value.Value)),
                        Delta: true,
                        Owner: q);
                }

            case StepPath.Program:
                {
                    var p = SqlProgram.Compile([.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" });
                    return new Run(
                        (row, w) => (w > 0 ? (Action<object?[]>)p.Table("t").Insert : p.Table("t").Delete)(row),
                        p.Step,
                        () => p.Outputs["v"].CurrentView.Select(e => (e.Key.ToArray(), e.Value.Value)),
                        Delta: false,
                        Owner: null);
                }

            default:
                {
                    Assert.True(SqlProgram.TryCompileParallel(
                        [.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" }, 2, out var compiled));
                    var p = compiled!;
                    return new Run(
                        (row, w) => (w > 0 ? (Action<object?[]>)p.Table("t").Insert : p.Table("t").Delete)(row),
                        p.Step,
                        () => p.Outputs["v"].CurrentView.Select(e => (e.Key.ToArray(), e.Value.Value)),
                        Delta: false,
                        Owner: p);
                }
        }
    }

    /// <summary>A compiled query or program, its view kept as sorted text lines: a delta path's
    /// deltas are summed here, a program's view is read as it stands.</summary>
    private sealed record Run(
        Action<object?[], long> Change,
        Action StepCircuit,
        Func<IEnumerable<(object?[] Values, long Weight)>> Read,
        bool Delta,
        IDisposable? Owner) : IDisposable
    {
        private readonly Dictionary<string, long> _view = new(StringComparer.Ordinal);

        public IReadOnlyList<string> View { get; private set; } = [];

        public void Push(object?[][] rows, long weight)
        {
            foreach (var row in rows)
            {
                Change(row, weight);
            }
        }

        public void Step()
        {
            StepCircuit();
            if (!Delta)
            {
                _view.Clear();
            }

            foreach (var (values, weight) in Read())
            {
                var line = string.Join("|", values.Select(v => Convert.ToString(v, CultureInfo.InvariantCulture) ?? "NULL"));
                _view[line] = _view.GetValueOrDefault(line) + weight;
            }

            View = [.. _view.Where(e => e.Value != 0).Select(e => e.Key + " x" + e.Value).Order(StringComparer.Ordinal)];
        }

        public void Dispose() => Owner?.Dispose();
    }
}
