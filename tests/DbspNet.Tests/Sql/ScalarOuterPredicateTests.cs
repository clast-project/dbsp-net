// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections;
using System.Reflection;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A predicate on outer columns alone runs below a scalar subquery's join, which then stores only the rows that pass
/// (issue #165). These tests say what moves and what it saves; <see cref="ScalarFilterFoldTests"/> checks the views
/// against answers from the raw rows (its outer_* cases).
/// </summary>
public class ScalarOuterPredicateTests
{
    private const string Sum = "(SELECT SUM(i.qty) FROM i)";
    private const string Correlated = "(SELECT SUM(i.qty) FROM i WHERE i.k = o.k)";

    private static readonly HashSet<string> Output = ["v"];

    private static string[] Program(string view) =>
    [
        "CREATE TABLE o (id BIGINT NOT NULL, k BIGINT, amt BIGINT)",
        "CREATE TABLE i (id BIGINT NOT NULL, k BIGINT, qty BIGINT)",
        "CREATE VIEW v AS " + view,
    ];

    private static IEnumerable<LogicalPlan> Nodes(LogicalPlan plan) =>
        PlanColumnLiveness.Children(plan).SelectMany(Nodes).Prepend(plan);

    private static int Conjuncts(LogicalPlan plan) =>
        plan is FilterPlan f ? ExpressionRewriter.SplitAnd(f.Predicate).Count : 0;

    /// <summary>(query, conjuncts directly below the topmost scalar join, conjuncts directly above it).</summary>
    [Theory]
    [InlineData($"SELECT o.id FROM o WHERE o.k = 1 AND o.amt > {Sum}", 1, 1)]
    [InlineData($"SELECT o.id FROM o WHERE o.amt > {Sum} AND o.k = 1 AND o.id < 5", 2, 1)]
    [InlineData($"SELECT o.id FROM o WHERE o.k = 1 AND o.amt > {Correlated}", 1, 1)]
    [InlineData($"SELECT o.id, {Sum} AS s FROM o WHERE o.k = 1", 1, 0)]
    [InlineData($"SELECT * FROM (SELECT o.id, o.k, {Sum} AS s FROM o) x WHERE x.k = 1", 1, 0)]
    [InlineData($"SELECT * FROM (SELECT o.id, o.k, {Correlated} AS s FROM o) x WHERE x.k = 1 AND x.s > 2", 1, 1)]

    // Below the join, a predicate that may raise would also raise for no reason the query gives.
    [InlineData($"SELECT o.id FROM o WHERE o.k + 1 = 2 AND o.amt > {Sum}", 0, 2)]
    [InlineData($"SELECT o.id FROM o WHERE 12 / o.k = 1 AND o.id < 5 AND o.amt > {Sum}", 1, 2)]

    // One conjunct reads both.
    [InlineData($"SELECT o.id FROM o WHERE o.k = 1 OR o.amt > {Sum}", 0, 1)]
    public void OnlySafeOuterPredicatesMove(string query, int below, int above)
    {
        var plan = PlanOptimizer.Optimize(SqlProgram.Resolve(Program(query), Output).Views[0].Query);
        var nodes = Nodes(plan).ToList();
        var join = nodes.First(n => n is ScalarSubqueryJoinPlan or CorrelatedScalarSubqueryJoinPlan);
        var outer = join is ScalarSubqueryJoinPlan s ? s.Input : ((CorrelatedScalarSubqueryJoinPlan)join).Input;
        Assert.Equal(below, Conjuncts(outer));
        Assert.Equal(above, nodes.Where(n => n is FilterPlan f && ReferenceEquals(f.Input, join)).Sum(Conjuncts));
    }

    /// <summary>A column whose expression raises carries it down with the predicate, past the projection and then the
    /// join below it, to a row that join drops.</summary>
    [Theory]
    [InlineData("(SELECT o.id, 12 / o.amt AS a FROM o JOIN i ON o.k = i.k)")]
    [InlineData("(SELECT DISTINCT y.id, y.a FROM (SELECT o.id, 12 / o.amt AS a FROM o JOIN i ON o.k = i.k) y WHERE y.id < 100)")]
    [InlineData("(SELECT o.id, 12 / o.amt AS a FROM o JOIN i ON o.k = i.k UNION ALL SELECT i.id, i.k AS a FROM i WHERE i.id > 100)")]
    public void AComputedColumnThatRaises_IsNotReadBelowAJoin(string derived)
    {
        var p = SqlProgram.Compile(Program($"SELECT x.id FROM {derived} x WHERE x.a > 2 AND x.id < {Sum}"), Output);
        p.Table("o").Push([([1L, 1L, 3L], 1), ([2L, 2L, 0L], 1)]);
        p.Table("i").Push([([1L, 1L, 9L], 1)]);
        p.Step();
        Assert.Equal(1L, Assert.Single(p.Outputs["v"].CurrentView).Key[0]);
    }

    /// <summary>A CTE's body is searched for such a column once, not once per path to it: here there are 2^40.</summary>
    [Fact]
    public async Task ACteReadOnManyPaths_IsSearchedOnce()
    {
        var ctes = Enumerable.Range(1, 40).Select(n => $"c{n} AS (SELECT id, k FROM c{n - 1} UNION ALL SELECT k AS id, id AS k FROM c{n - 1})");
        var view = $"WITH c0 AS (SELECT id, k FROM o), {string.Join(", ", ctes)} SELECT x.id FROM c40 x WHERE x.k = 1 AND x.id > {Sum}";
        var query = SqlProgram.Resolve(Program(view), Output).Views[0].Query;
        var plan = await Task.Run(() => PlanOptimizer.Optimize(query)).WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(1, Conjuncts(Nodes(plan).OfType<ScalarSubqueryJoinPlan>().Single().Input));
    }

    /// <summary>The join keeps the rows that pass, and a scalar that moves reads only those, on each compile path. Of an ordered
    /// outer side (<see cref="ScalarOrder"/>) it reads those between the thresholds: here each of them changes its answer.</summary>
    [Theory]
    [InlineData($"SELECT o.id FROM o WHERE o.k = 1 AND o.amt >= {Sum}", false, 10)]
    [InlineData($"SELECT o.id FROM o WHERE o.k = 1 AND o.amt >= {Sum}", true, 10)]
    [InlineData($"SELECT o.id FROM o WHERE o.k = 1 AND o.amt >= {Correlated}", false, 100)]
    [InlineData($"SELECT o.id FROM o WHERE o.k = 1 AND o.amt >= {Correlated}", true, 100)]
    public void OnlyTheRowsThatPassAreStored(string query, bool typed, int scanned)
    {
        var p = SqlProgram.Compile(Program(query), Output, ArrowSqlSnapshotCodecs.Instance, new CompileOptions { TypeEligibleProgramViews = typed });
        p.Table("o").Push([.. Enumerable.Range(0, 1000).Select(n => (new object?[] { (long)n, (long)(n % 10), (long)n }, 1L))]);
        p.Table("i").Push([([0L, 1L, 500L], 1)]);
        p.Step();
        Assert.Equal(50, p.Outputs["v"].CurrentView.Count);

        // Without the pushdown, all 1000. (The operator's RetainedRows counts keys, of which there are few either way.)
        Assert.Equal(100, StoredOuterRows(p.Circuit));
        p.Table("i").Push([([1L, 1L, 100L], 1)]);
        p.Step();
        Assert.Equal(40, p.Outputs["v"].CurrentView.Count);
        if (p.Circuit.Operators.OfType<FilteredScalarJoinOp>().SingleOrDefault() is { } fold)
        {
            Assert.Equal(scanned, fold.ScannedRows);
        }
    }

    /// <summary>The rows in the left trace of the circuit's one join, whichever operator and trace hold them.</summary>
    private static long StoredOuterRows(RootCircuit circuit)
    {
        const BindingFlags Any = BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;
        var trace = Assert.Single(circuit.Operators.Select(o => o.GetType().GetField("_leftTrace", Any)?.GetValue(o)).OfType<object>());
        if (trace is BlockedGroupTrace blocked)
        {
            return blocked.Trace.Entries;
        }

        var groups = (IEnumerable)trace.GetType().GetProperty("Current", Any)!.GetValue(trace)!;
        return groups.Cast<object>().Sum(g =>
        {
            var group = g.GetType().GetProperty("Value")!.GetValue(g)!;
            return (long)(int)group.GetType().GetProperty("Count")!.GetValue(group)!;
        });
    }

    /// <summary>When the whole filter goes below and nothing shows the scalar, a move emits nothing.</summary>
    [Theory]
    [InlineData(Sum)]
    [InlineData(Correlated)]
    public void NoFilterLeft_AMoveEmitsNothing(string scalar)
    {
        var p = SqlProgram.Compile(Program($"SELECT x.id FROM (SELECT o.id, o.k, {scalar} AS s FROM o) x WHERE x.k = 1"), Output);
        p.Table("o").Push([.. Enumerable.Range(0, 1000).Select(n => (new object?[] { (long)n, 1L, (long)n }, 1L))]);
        p.Step();
        Assert.Equal(1000, p.Outputs["v"].CurrentView.Count);
        p.Table("i").Push([([0L, 1L, 500L], 1)]);
        p.Step();
        Assert.Equal(1000, p.Outputs["v"].CurrentView.Count);
        Assert.InRange(p.Circuit.CollectStats().Max(s => s.LastOutputRows), 0, 1);
    }

    /// <summary>With no filter a move changes no row's answer, so it reads none of them.</summary>
    [Theory]
    [InlineData(Sum)]
    [InlineData(Correlated)]
    public void NoFilterLeft_AMoveScansNothing(string scalar)
    {
        var p = SqlProgram.Compile(Program($"SELECT x.id FROM (SELECT o.id, {scalar} AS s FROM o) x"), Output);
        p.Table("o").Push([.. Enumerable.Range(0, 1000).Select(n => (new object?[] { (long)n, 1L, (long)n }, 1L))]);
        p.Step();
        p.Table("i").Push([([0L, 1L, 5L], 1)]);
        p.Step();
        p.Table("i").Push([([1L, 1L, 5L], 1)]);
        p.Table("o").Push([([1000L, 1L, 1L], 1), ([0L, 1L, 0L], -1)]); // the tick's own rows still come and go
        p.Step();
        Assert.Equal(Enumerable.Range(1, 1000).Select(n => (long)n), p.Outputs["v"].CurrentView.Select(e => (long)e.Key[0]!).Order());
        Assert.Equal(0, Assert.Single(p.Circuit.Operators.OfType<FilteredScalarJoinOp>()).ScannedRows);
    }

    /// <summary>But a scalar that becomes an error fails the step for each row still there, and only for those.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void NoFilterLeft_AScalarThatBecomesAnError_IsStillRaised(bool rowGoesToo)
    {
        var p = SqlProgram.Compile(Program("SELECT x.id FROM (SELECT o.id, (SELECT 12 / COUNT(*) FROM i WHERE i.k = o.k) AS s FROM o) x"), Output);
        p.Table("o").Push([([0L, 1L, 0L], 1), ([1L, 2L, 0L], 1)]);
        p.Table("i").Push([([0L, 1L, 5L], 1), ([1L, 2L, 5L], 1)]);
        p.Step();
        Assert.Equal(2, p.Outputs["v"].CurrentView.Count);

        p.Table("i").Push([([0L, 1L, 5L], -1)]);
        if (rowGoesToo)
        {
            p.Table("o").Push([([0L, 1L, 0L], -1)]);
            p.Step();
            Assert.Equal(1L, Assert.Single(p.Outputs["v"].CurrentView).Key[0]);
        }
        else
        {
            var error = Assert.ThrowsAny<Exception>(p.Step);
            Assert.Contains(nameof(DivideByZeroException), error.ToString(), StringComparison.Ordinal);
        }
    }
}
