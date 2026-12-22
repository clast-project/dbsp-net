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
