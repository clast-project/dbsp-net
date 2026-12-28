// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.Linq;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>How often a subquery is resolved and how often its plan is used: the first decides how long a query takes to
/// compile, the second which operators it gets, and so which saved state fits it.</summary>
public class SubqueryPlanTests
{
    private static readonly string[] Tables =
    [
        "CREATE TABLE a (k INT NOT NULL, v INT)",
        "CREATE TABLE b (k INT NOT NULL, v INT)",
        "CREATE TABLE c (k INT NOT NULL, v INT)",
    ];

    private static LogicalPlan Plan(string sql)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var table in Tables)
        {
            resolver.Resolve(Parser.ParseStatement(table));
        }

        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
    }

    /// <summary>A subquery is resolved once at each level: nested twice as deep, a query takes about twice the memory to
    /// resolve. Resolved twice at a level, first to see what it reads, twelve levels would take 64 times what six do.</summary>
    [Theory]
    [InlineData("SELECT v FROM b WHERE EXISTS (@)")]
    [InlineData("SELECT v FROM b WHERE v = 1 OR EXISTS (@)")]
    [InlineData("SELECT v FROM b WHERE v = 1 OR v IN (@)")]
    [InlineData("SELECT (SELECT MAX(v) FROM (@) AS q) AS v, COUNT(*) AS n FROM b GROUP BY 1")]
    [InlineData("SELECT (SELECT MAX(v) FROM (@) AS q WHERE q.v = b.k) AS v, COUNT(*) AS n FROM b GROUP BY 1")]
    // Evaluated for the values the outer rows have.
    [InlineData("SELECT b.v FROM b WHERE EXISTS (SELECT 1 FROM (@) AS q WHERE q.v = b.v AND q.v < b.k)")]
    [InlineData("SELECT (SELECT MAX(v) FROM (@) AS q WHERE q.v = b.k AND q.v < b.v) AS v, COUNT(*) AS n FROM b GROUP BY 1")]
    [InlineData("SELECT v FROM a WHERE a.v > (SELECT SUM(b.v + (SELECT MAX(v) FROM (@) AS q WHERE q.v = b.k)) FROM b WHERE b.k = a.v)")]
    public void ANestedSubquery_IsResolvedOnce(string level)
    {
        Bytes(6);
        var six = Bytes(6);
        var twelve = Bytes(12);
        Assert.True(twelve < 8 * six, $"{six} bytes for 6 levels, {twelve} for 12");

        long Bytes(int depth)
        {
            var sql = "SELECT v FROM a";
            for (var i = 0; i < depth; i++)
            {
                sql = level.Replace("@", sql, StringComparison.Ordinal);
            }

            var before = GC.GetAllocatedBytesForCurrentThread();
            Plan(sql);
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
    }

    /// <summary>Nor does a subquery cost more at each level that reads two queries around it: what is evaluated for the
    /// values of one is evaluated for those of the other too, and a plan read twice is still one.</summary>
    [Fact]
    public void ANestedSubquery_ThatReadsTwoLevels_DoesNotDoubleThePlan()
    {
        Nodes(6);
        var six = Nodes(6);
        var twelve = Nodes(12);
        Assert.True(twelve < 6 * six, $"{six} nodes for 6 levels, {twelve} for 12");

        static int Nodes(int depth)
        {
            var sql = $"SELECT 1 FROM b AS t{depth} WHERE t{depth}.k = t{depth - 1}.k AND t{depth}.v < t{depth - 2}.v";
            for (var i = depth - 1; i >= 2; i--)
            {
                sql = $"SELECT 1 FROM b AS t{i} WHERE t{i}.k = t{i - 1}.k AND t{i}.v < t{i - 2}.v AND EXISTS ({sql})";
            }

            sql = $"SELECT v FROM a AS t0 WHERE EXISTS (SELECT 1 FROM b AS t1 WHERE t1.k = t0.k AND EXISTS ({sql}))";
            return Distinct(PlanOptimizer.Optimize(Plan(sql))).Count;
        }
    }

    /// <summary>EXISTS holds its query twice, the second time under a COUNT. Only the first is compared and hashed:
    /// with both, the hash of a nested one would take twice the time at every level.</summary>
    [Fact]
    public void AnExists_IsItsSubquery_NotItsCount()
    {
        var query = new SubqueryExpression((SqlQuery)Parser.ParseStatement("SELECT 1 FROM a"));
        var count = new SubqueryExpression((SqlQuery)Parser.ParseStatement("SELECT COUNT(*) FROM a"));
        var other = new SubqueryExpression((SqlQuery)Parser.ParseStatement("SELECT 1 FROM b"));
        Assert.Equal(new ExistsExpression(query, count), new ExistsExpression(query, other));
        Assert.Equal(new ExistsExpression(query, count).GetHashCode(), new ExistsExpression(query, other).GetHashCode());
        Assert.NotEqual(new ExistsExpression(query, count), new ExistsExpression(other, count));
    }

    /// <summary>An uncorrelated EXISTS in a WHERE, at its top level or below it, is one row, the sign of a COUNT, and
    /// compiles to the plan it always had.</summary>
    [Theory]
    [InlineData("SELECT v FROM a WHERE EXISTS (SELECT v FROM b)", "@")]
    [InlineData("SELECT v FROM a WHERE v = 1 OR EXISTS (SELECT v FROM b)", "v = 1 OR @")]
    public void AnUncorrelatedExists_InAWhere_IsTheSignOfACount(string exists, string where)
    {
        var written = "SELECT v FROM a WHERE " + where.Replace(
            "@", "COALESCE((SELECT SIGN(COUNT(*)) FROM (SELECT v FROM b) AS x), 0) > 0", StringComparison.Ordinal);
        Assert.Equal(PlanFingerprint.OfQuery(Plan(written)), PlanFingerprint.OfQuery(Plan(exists)));
    }

    /// <summary>A nullable IN reads its subquery for the matches and for the NULLs, from one plan, so its operators are
    /// built once.</summary>
    [Fact]
    public void ANullableIn_HasOnePlanOfItsSubquery()
    {
        var plan = Plan("SELECT v IN (SELECT v FROM b WHERE k IN (SELECT k FROM c)) AS i FROM a");
        Assert.Single(Distinct(plan).OfType<SemiJoinPlan>());
    }

    private static HashSet<LogicalPlan> Distinct(LogicalPlan plan)
    {
        var seen = new HashSet<LogicalPlan>(ReferenceEqualityComparer.Instance);
        var pending = new Stack<LogicalPlan>([plan]);
        while (pending.TryPop(out var next))
        {
            if (seen.Add(next))
            {
                foreach (var child in PlanColumnLiveness.Children(next))
                {
                    pending.Push(child);
                }
            }
        }

        return seen;
    }
}
