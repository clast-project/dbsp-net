// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.Linq;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A plan node with two parents stays one node through the optimizer, and each walk over a plan visits
/// it a bounded number of times (issue #129). <see cref="SingleRowGuard"/> uses the subquery it guards
/// twice, so the optimizer used to give the circuit two copies of a scalar subquery's operators and
/// state, and 2^depth of them when nested.
/// </summary>
public class SharedPlanNodeTests
{
    private static readonly string[] Ddl =
    [
        "CREATE TABLE t (x INT NOT NULL)",
        "CREATE TABLE u (k INT NOT NULL, v INT NOT NULL)",
        "CREATE TABLE w (k INT NOT NULL, v INT NOT NULL)",
    ];

    private const string InBody =
        "SELECT (SELECT k FROM u WHERE k IN (SELECT k FROM w) AND v = 5) AS s FROM t";

    private const string ExistsBody =
        "SELECT (SELECT k FROM u WHERE EXISTS (SELECT 1 FROM w WHERE w.k = u.k) AND v = 5) AS s FROM t";

    private const string ScalarBody =
        "SELECT (SELECT k FROM u WHERE v = (SELECT MIN(v) FROM u)) AS s FROM t";

    private static string Nested(int depth)
    {
        var sql = "SELECT x FROM t";
        for (var i = 0; i < depth; i++)
        {
            sql = $"SELECT ({sql}) + 1 AS x FROM t";
        }

        return sql;
    }

    private static LogicalPlan Plan(string sql)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var s in Ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
    }

    public static TheoryData<string> Queries() => new() { InBody, ExistsBody, ScalarBody, Nested(3), Nested(8) };

    /// <summary>The plan as resolved compiles its shared subquery once, so the optimized plan must not
    /// have more operators.</summary>
    [Theory]
    [MemberData(nameof(Queries))]
    public void OptimizingDoesNotDuplicateASharedSubquery(string sql)
    {
        var plan = Plan(sql);
        var asResolved = PlanToCircuit.Compile(plan).Circuit.Operators.Count;
        var optimized = PlanToCircuit.Compile(PlanOptimizer.Optimize(plan)).Circuit.Operators.Count;
        Assert.True(optimized <= asResolved, $"{optimized} operators optimized, {asResolved} as resolved");
    }

    [Fact]
    public void AGuardedSubqueryKeepsItsRowsOnce()
    {
        var plan = Plan(InBody);
        Assert.Equal(Retained(plan), Retained(PlanOptimizer.Optimize(plan)));

        static long Retained(LogicalPlan plan)
        {
            var query = PlanToCircuit.Compile(plan);
            query.Table("t").Insert(1);
            query.Table("u").Push(Enumerable.Range(0, 100).Select(i => (new object?[] { i, i }, 1L)));
            query.Table("w").Push(Enumerable.Range(0, 100).Select(i => (new object?[] { i, i }, 1L)));
            query.Step();
            Assert.Equal(1L, query.WeightOf(5).Value);
            return query.CollectStats().Sum(s => s.RetainedRows);
        }
    }

    [Fact]
    public void NestedSubqueriesFollowTheirTable()
    {
        var query = PlanToCircuit.Compile(PlanOptimizer.Optimize(Plan(Nested(5))));
        query.Table("t").Insert(10);
        query.Step();
        Assert.Equal(1L, query.WeightOf(15).Value);

        query.Table("t").Delete(10);
        query.Table("t").Insert(20);
        query.Step();
        Assert.Equal(-1L, query.WeightOf(15).Value);
        Assert.Equal(1L, query.WeightOf(25).Value);
    }

    /// <summary>Each compile path at a depth with 2^40 paths to the innermost node: any walk that takes
    /// every path would never finish.</summary>
    [Fact]
    public void DeepNestingCompilesOnEveryPath()
    {
        const int depth = 40;
        var plan = Plan(Nested(depth));
        var optimized = PlanOptimizer.Optimize(plan);
        PlanToCircuit.Compile(optimized);
        PlanToCircuit.Compile(optimized, options: new CompileOptions { ShareArrangements = true });
        Assert.True(PlanToCircuit.TryCompileParallel(optimized, 2, out var parallel));
        parallel!.Dispose();
        Assert.Empty(PlanToCircuit.ParallelBlockers(optimized));

        var program = SqlProgram.Resolve(
            [.. Ddl, "CREATE VIEW base AS SELECT x FROM t", "CREATE VIEW deep AS " + Nested(depth).Replace("FROM t", "FROM base", StringComparison.Ordinal)],
            new HashSet<string>(StringComparer.Ordinal) { "deep" });
        PlanToCircuit.CompileProgram(program.Tables, program.Views);
    }

    /// <summary>A name or CTE under a shared node has more than one reference, so it isn't taken for
    /// a single use, which would compile in place.</summary>
    [Fact]
    public void AReferenceUnderASharedNodeCountsMoreThanOnce()
    {
        var scan = Plan("SELECT x FROM t");
        Assert.Equal(1, PlanToCircuit.CountReferences(scan).Scans["t"]);

        var cte = new CteRef("c", scan);
        var shared = new DistinctPlan(new DistinctPlan(new CteScanPlan(cte, scan.Schema)));
        var counts = PlanToCircuit.CountReferences(new DifferencePlan(shared, shared));
        Assert.Equal(2, counts.Ctes[cte]);
        Assert.Equal(1, counts.Scans["t"]);
    }

    /// <summary>A shared node read for different columns demands all of them.</summary>
    [Fact]
    public void ColumnLivenessUnitesTheDemandsOnASharedNode()
    {
        var scan = Plan("SELECT k, v FROM u");
        var narrow = (ProjectPlan)Plan("SELECT k FROM u");
        ProjectPlan Only(int column) => new(
            scan,
            [new ProjectionItem(new ResolvedColumn(column, scan.Schema[column].Type), "c", null)],
            narrow.Schema);
        var plan = new UnionAllPlan([Only(0), Only(1), Only(0)], narrow.Schema);
        var live = PlanColumnLiveness.LiveScanColumns(plan, new HashSet<int> { 0 });
        Assert.Equal([0, 1], live["u"].Order());
    }
}
