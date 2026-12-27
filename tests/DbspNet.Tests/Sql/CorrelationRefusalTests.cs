// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A correlated subquery is a join on the equalities of its own WHERE with columns of the query around it. What
/// cannot be one is refused by name: the outer column and the clause that reads it, or what stands above the WHERE.
/// </summary>
public class CorrelationRefusalTests
{
    private static readonly string[] Tables =
    [
        "CREATE TABLE a (k INT NOT NULL, v INT)",
        "CREATE TABLE b (k INT NOT NULL, v INT)",
        "CREATE TABLE c (k INT NOT NULL, v INT)",
    ];

    private static void Compile(string sql) => SqlProgram.Compile(
        [.. Tables, "CREATE VIEW o AS " + sql], new HashSet<string>(["o"], StringComparer.Ordinal));

    [Theory]
    [InlineData("a.v", "in its select list", "SELECT k FROM a WHERE EXISTS (SELECT a.v FROM b WHERE b.k = a.k)")]
    [InlineData("a.v", "in its select list", "SELECT (SELECT MAX(b.v) + a.v FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("a.v", "in the argument of an aggregate", "SELECT (SELECT MAX(b.v + a.v) FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("a.v", "in the argument of an aggregate", "SELECT (SELECT MAX(a.v) FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("a.v", "in the argument of an aggregate", "SELECT (SELECT MEDIAN(a.v) FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("a.v", "in its GROUP BY", "SELECT (SELECT MAX(b.v) FROM b WHERE b.k = a.k GROUP BY a.v) FROM a")]
    [InlineData("a.v", "in its GROUP BY", "SELECT (SELECT MAX(b.v) FROM b WHERE b.k = a.k GROUP BY b.v + a.v) FROM a")]
    [InlineData("a.v", "in its HAVING", "SELECT (SELECT MAX(b.v) FROM b WHERE b.k = a.k HAVING MAX(b.v) > a.v) FROM a")]
    [InlineData("a.v", "in the ON of a join", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON b.k = c.k AND c.v = a.v)")]
    [InlineData("a.k", "in a derived table of its FROM", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM (SELECT k FROM b WHERE b.k = a.k) AS d)")]
    // The derived table of a partitioned TOP-K is resolved on a path of its own.
    [InlineData("a.k", "in a derived table of its FROM", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM (SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM b WHERE b.k = a.k) AS t WHERE rn <= 1 AND t.v = a.v)")]
    [InlineData("a.k", "in a derived table of its FROM", "SELECT (SELECT COUNT(*) FROM (SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM b WHERE b.k = a.k) AS t WHERE rn <= 1) FROM a")]
    [InlineData("a.v", "in a window function", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM (SELECT k, RANK() OVER (PARTITION BY a.v ORDER BY v) AS rn FROM b) AS t WHERE rn <= 2 AND t.k = a.k)")]
    [InlineData("a.k", "in a CTE of its WITH", "SELECT k FROM a WHERE EXISTS (WITH q AS (SELECT v FROM b WHERE b.k = a.k) SELECT 1 FROM q)")]
    [InlineData("a.k", "in a CTE of its WITH", "SELECT k FROM a WHERE EXISTS (WITH RECURSIVE q AS (SELECT v FROM b WHERE b.k = a.k UNION ALL SELECT v + 1 AS v FROM q WHERE v < 3) SELECT 1 FROM q)")]
    [InlineData("a.k", "in a CTE of its WITH", "SELECT k FROM a WHERE EXISTS (WITH RECURSIVE q AS (SELECT v FROM b UNION ALL SELECT v + 1 AS v FROM q WHERE v < a.k) SELECT 1 FROM q)")]
    [InlineData("a.v", "in its ORDER BY", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k ORDER BY a.v)")]
    [InlineData("a.v", "in its ORDER BY", "SELECT k FROM a WHERE v IN (SELECT COUNT(*) FROM b GROUP BY k ORDER BY a.v LIMIT 1)")]
    [InlineData("a.k", "in a branch of a UNION, INTERSECT or EXCEPT", "SELECT k FROM a WHERE v IN (SELECT v FROM b WHERE b.k = a.k UNION ALL SELECT v FROM c)")]
    [InlineData("a.k", "in a window function", "SELECT k FROM a WHERE v IN (SELECT SUM(v) OVER (PARTITION BY a.k ORDER BY v) FROM b WHERE b.k = a.k)")]
    [InlineData("a.v", "on the left of an IN", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE a.v IN (SELECT v FROM c WHERE c.k = b.k))")]
    [InlineData("a.v", "in its WHERE other than in an equality", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v > a.v)")]
    [InlineData("a.v", "in its WHERE other than in an equality", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND (b.v = a.v OR b.v = 1))")]
    [InlineData("t.v", "in its WHERE other than in an equality", "SELECT (SELECT COUNT(*) FROM b AS x WHERE x.v < t.v) FROM a AS t")]
    // A position whose item cannot be resolved is refused for what is wrong with the item.
    [InlineData("a.v", "in the ON of a join", "SELECT EXISTS (SELECT 1 FROM b JOIN c ON b.k = c.k AND c.v = a.v) AS e, COUNT(*) FROM a GROUP BY 1")]
    [InlineData("a.v", "in the argument of an aggregate", "SELECT (SELECT MAX(b.v + a.v) FROM b WHERE b.k = a.k) AS m, COUNT(*) FROM a GROUP BY 1")]
    [InlineData("a.k", "in two equalities of its WHERE", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.v = a.k)")]
    public void AReadTheJoinCannotTake_NamesTheColumnAndTheClause(string column, string where, string sql)
    {
        var e = Assert.Throws<ResolveException>(() => Compile(sql));
        Assert.Contains($"the outer column '{column}' {where}", e.Message, StringComparison.Ordinal);
    }

    /// <summary>The join is with the rows of the query around the subquery, so a read further out is refused,
    /// in every form of the inner subquery.</summary>
    [Theory]
    [InlineData("EXISTS (SELECT 1 FROM c WHERE c.k = b.k AND c.v = a.v)")]
    [InlineData("NOT EXISTS (SELECT 1 FROM c WHERE c.v = a.v)")]
    [InlineData("b.v IN (SELECT v FROM c WHERE c.k = a.v)")]
    [InlineData("(b.v = 1 OR EXISTS (SELECT 1 FROM c WHERE c.k = a.v))")]
    [InlineData("b.v = (SELECT MAX(v) FROM c WHERE c.k = a.v)")]
    // The second of two subqueries in a key: the first has laid a column on the rows by then.
    [InlineData("b.v = 1 OR EXISTS (SELECT (SELECT MAX(v) FROM c WHERE c.k = b.v) + (SELECT MAX(v) FROM c WHERE c.k = a.v) AS x, COUNT(*) FROM b GROUP BY 1)")]
    public void AReadTwoLevelsOut_IsNamed(string condition)
    {
        var e = Assert.Throws<ResolveException>(() => Compile(
            $"SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND {condition})"));
        Assert.Contains("the outer column 'a.v' of a query further out", e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("IN or EXISTS subquery with DISTINCT", "SELECT k FROM a WHERE v IN (SELECT DISTINCT v FROM b WHERE b.k = a.k)")]
    [InlineData("IN or EXISTS subquery with GROUP BY or an aggregate", "SELECT k FROM a WHERE v IN (SELECT v FROM b WHERE b.k = a.k GROUP BY v)")]
    [InlineData("IN or EXISTS subquery with HAVING", "SELECT k FROM a WHERE v IN (SELECT v FROM b WHERE b.k = a.k GROUP BY v HAVING COUNT(*) > 1)")]
    [InlineData("IN or EXISTS subquery with a window function", "SELECT k FROM a WHERE v IN (SELECT SUM(v) OVER (PARTITION BY k ORDER BY v) FROM b WHERE b.k = a.k)")]
    [InlineData("IN or EXISTS subquery with a subquery in its select list", "SELECT k FROM a WHERE v IN (SELECT (SELECT MAX(v) FROM c) FROM b WHERE b.k = a.k)")]
    [InlineData("scalar subquery with DISTINCT", "SELECT (SELECT DISTINCT v FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("scalar subquery with HAVING", "SELECT (SELECT MAX(b.v) FROM b WHERE b.k = a.k HAVING MAX(b.v) > 1) FROM a")]
    [InlineData("scalar subquery with a subquery in the argument of its aggregate", "SELECT (SELECT SUM((SELECT MAX(c.v) FROM c WHERE c.k = b.v)) FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("scalar subquery without an aggregate", "SELECT (SELECT v FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("LIMIT / OFFSET inside a correlated subquery", "SELECT k FROM a WHERE v IN (SELECT v FROM b WHERE b.k = a.k ORDER BY v LIMIT 1)")]
    public void WhatStandsAboveTheWhere_IsNamed(string what, string sql)
    {
        var e = Assert.Throws<ResolveException>(() => Compile(sql));
        Assert.Contains(what, e.Message, StringComparison.Ordinal);
    }

    /// <summary>Where no subquery can stand yet, the message says where one can.</summary>
    [Theory]
    [InlineData("a scalar subquery is not supported here", "SELECT k, SUM(v) OVER (PARTITION BY k ORDER BY v) AS s, (SELECT MAX(v) FROM b) AS m FROM a")]
    [InlineData("a scalar subquery is not supported here", "SELECT a.k FROM a JOIN b ON a.k = b.k AND a.v = (SELECT MAX(v) FROM b)")]
    [InlineData("IN (subquery) is not supported here", "SELECT k, SUM(v) OVER (PARTITION BY k ORDER BY v) AS s, v IN (SELECT v FROM b) AS i FROM a")]
    public void ASubqueryWhereNoneCanStand_IsRefused(string what, string sql)
    {
        var e = Assert.Throws<ResolveException>(() => Compile(sql));
        Assert.Contains(what + "; it may stand in WHERE, SELECT, HAVING, a GROUP BY key and an aggregate's argument", e.Message, StringComparison.Ordinal);
    }

    /// <summary>A name is looked up level by level, the nearest first, so a nearer one hides one further out.</summary>
    [Fact]
    public void ANearerName_HidesOneFurtherOut()
    {
        // x has no v; b's is one level out and joins, a's would be two.
        Compile("SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND EXISTS "
            + "(SELECT 1 FROM (SELECT k AS j FROM c) AS x WHERE x.j = v))");

        // Only a has w; the message names it, not an unknown column.
        var e = Assert.Throws<ResolveException>(() => Compile(
            "SELECT k FROM (SELECT k, v AS w FROM a) AS a WHERE EXISTS "
            + "(SELECT 1 FROM b WHERE b.k = a.k AND EXISTS (SELECT 1 FROM c WHERE c.k = w))"));
        Assert.Contains("'a.w' of a query further out", e.Message, StringComparison.Ordinal);

        Assert.Contains("unknown column 'nope'", Assert.Throws<ResolveException>(() => Compile(
            "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = nope)")).Message, StringComparison.Ordinal);
    }

    /// <summary>A column a grouped query has before its groups is still that query's name: it is refused there and
    /// does not reach the query further out that has one of the same name.</summary>
    [Theory]
    [InlineData("EXISTS (SELECT 1 FROM b WHERE b.k = w)")]
    [InlineData("w IN (SELECT v FROM b)")]
    [InlineData("w = 1")]
    public void AColumnOutsideTheGroups_DoesNotReachFurtherOut(string having)
    {
        var e = Assert.Throws<ResolveException>(() => Compile(
            "SELECT k FROM (SELECT k, v AS w FROM a) AS a WHERE a.k IN "
            + $"(SELECT k FROM (SELECT k, v AS w FROM c) AS c GROUP BY k HAVING {having})"));
        Assert.Contains("column 'w' must appear in GROUP BY or in an aggregate", e.Message, StringComparison.Ordinal);
    }
}
