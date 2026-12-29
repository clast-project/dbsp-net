// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A correlated subquery is evaluated for the values the outer rows have, all at once: an equality links the rows it
/// reads to them. Where there is none, or where a clause would have to work for each outer row apart, it is refused, by
/// the name of the outer column.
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

    private static string Fingerprint(string sql)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var table in Tables)
        {
            resolver.Resolve(Parser.ParseStatement(table));
        }

        return PlanFingerprint.OfQuery(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query);
    }

    [Theory]
    [InlineData("a.v", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v > a.v)")]
    [InlineData("t.v", "SELECT (SELECT COUNT(*) FROM b AS x WHERE x.v < t.v) FROM a AS t")]
    [InlineData("a.v", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v = a.v OR b.v = 1)")]
    [InlineData("a.v", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v + a.v = 0)")]
    [InlineData("a.v", "SELECT (SELECT SUM(b.v * a.v) FROM b) FROM a")]
    [InlineData("a.v", "SELECT (SELECT MAX(b.v) FROM b HAVING MAX(b.v) > a.v) FROM a")]
    [InlineData("a.v", "SELECT EXISTS (SELECT 1 FROM b JOIN c ON b.k = c.k AND c.v > a.v) AS e, COUNT(*) FROM a GROUP BY 1")]
    // One branch is linked, the other would be read for every outer row.
    [InlineData("a.k", "SELECT k FROM a WHERE v IN (SELECT v FROM b WHERE b.k = a.k UNION ALL SELECT v FROM c)")]
    [InlineData("a.v", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE a.v IN (SELECT v FROM c WHERE c.k = b.k))")]
    // The rows a LEFT JOIN keeps are b's, and nothing links them.
    [InlineData("a.k", "SELECT (SELECT COUNT(*) FROM b LEFT JOIN c ON c.k = b.k AND c.v = a.k) FROM a")]
    // The rows of x are linked to no row of a, whatever links the subquery in their condition.
    [InlineData("a.v", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND EXISTS (SELECT 1 FROM b AS x WHERE EXISTS (SELECT 1 FROM c WHERE c.v = a.v)))")]
    // The second branch: a.v links the first.
    [InlineData("a.k", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM (SELECT b.k + a.k AS j FROM b WHERE b.k = a.v UNION ALL SELECT k FROM c) AS u WHERE u.j = 1)")]
    // Two levels out, for the query around: b is linked to no row of a.
    [InlineData("a.v", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE NOT EXISTS (SELECT 1 FROM c WHERE c.k = b.k AND c.v = a.v))")]
    public void AReadNoEqualityLinks_NamesTheColumn(string column, string sql)
    {
        var e = Assert.Throws<ResolveException>(() => Compile(sql));
        Assert.Contains($"the outer column '{column}', but no equality", e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("a.v", "in the argument of an aggregate that reads no column of its own query", "SELECT (SELECT MAX(a.v) FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("a.v", "in the argument of an aggregate that reads no column of its own query", "SELECT (SELECT MEDIAN(a.v) FROM b WHERE b.k = a.k) FROM a")]
    // A subquery beside the column, or the only one to read it, makes the aggregate no other query's.
    [InlineData("a.v", "in the argument of an aggregate that reads no column of its own query", "SELECT k, EXISTS (SELECT MAX(a.v + (SELECT COUNT(*) FROM b AS c)) FROM b WHERE b.k = a.k) FROM a GROUP BY k, v")]
    [InlineData("a.v", "in the argument of an aggregate that reads no column of its own query", "SELECT (SELECT MAX((SELECT COUNT(*) FROM c WHERE c.k = a.v)) FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("a.v", "in the argument of an aggregate that reads no column of its own query", "SELECT (SELECT SUM(CASE WHEN EXISTS (SELECT 1 FROM c WHERE c.k = a.v) THEN 1 ELSE 0 END) FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("a.v", "in the argument of an aggregate that reads no column of its own query", "SELECT (SELECT SUM(CASE WHEN a.v IN (SELECT v FROM c) THEN 1 ELSE 0 END) FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("a.k", "in the argument of an aggregate that reads no column of its own query", "SELECT (SELECT SUM(CASE WHEN a.k IN (SELECT k FROM c) THEN 1 ELSE 0 END) FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("a.v", "in the argument of an aggregate that reads no column of its own query", "SELECT (SELECT MEDIAN((SELECT MAX(v) FROM c) + a.v) FROM b WHERE b.k = a.k) FROM a")]
    [InlineData("a.v", "in the argument of an aggregate that reads no column of its own query", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k GROUP BY b.v HAVING MIN(a.v + (SELECT COUNT(*) FROM c)) > 1)")]
    [InlineData("a.v", "below a window function", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM (SELECT k, RANK() OVER (PARTITION BY a.v ORDER BY v) AS rn FROM b) AS t WHERE rn <= 2 AND t.k = a.k)")]
    [InlineData("a.k", "in a window function", "SELECT k FROM a WHERE v IN (SELECT SUM(v) OVER (PARTITION BY a.k ORDER BY v) FROM b WHERE b.k = a.k)")]
    [InlineData("a.k", "below a window function", "SELECT k FROM a WHERE v IN (SELECT SUM(v) OVER (PARTITION BY k ORDER BY v) FROM b WHERE b.k = a.k)")]
    [InlineData("a.k", "below a window function", "SELECT k FROM a WHERE v IN (SELECT LAG(v) OVER (PARTITION BY k ORDER BY v) FROM b WHERE b.k = a.k)")]
    [InlineData("a.k", "below a window function", "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM (SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM b WHERE b.k = a.k) AS t WHERE rn <= 1 AND t.v = a.v)")]
    [InlineData("a.k", "below a window function", "SELECT (SELECT COUNT(*) FROM (SELECT k, RANK() OVER (PARTITION BY k ORDER BY v) AS rn FROM b WHERE b.k = a.k) AS t WHERE rn <= 1) FROM a")]
    [InlineData("a.k", "in a CTE of its WITH", "SELECT k FROM a WHERE EXISTS (WITH q AS (SELECT v FROM b WHERE b.k = a.k) SELECT 1 FROM q)")]
    [InlineData("a.k", "in a CTE of its WITH", "SELECT k FROM a WHERE EXISTS (WITH RECURSIVE q AS (SELECT v FROM b WHERE b.k = a.k UNION ALL SELECT v + 1 AS v FROM q WHERE v < 3) SELECT 1 FROM q)")]
    [InlineData("a.k", "in a CTE of its WITH", "SELECT k FROM a WHERE EXISTS (WITH RECURSIVE q AS (SELECT v FROM b UNION ALL SELECT v + 1 AS v FROM q WHERE v < a.k) SELECT 1 FROM q)")]
    [InlineData("a.k", "on the side of an outer join that is filled up with NULLs, or in its ON", "SELECT (SELECT COUNT(*) FROM c LEFT JOIN (SELECT v FROM b WHERE b.k = a.k) AS d ON d.v = c.v) FROM a")]
    [InlineData("a.k", "on the side of an outer join that is filled up with NULLs, or in its ON", "SELECT (SELECT COUNT(*) FROM c FULL JOIN (SELECT v FROM b WHERE b.k = a.k) AS d ON d.v = c.v) FROM a")]
    public void AReadTheDomainDoesNotReach_NamesTheColumnAndTheClause(string column, string where, string sql)
    {
        var e = Assert.Throws<ResolveException>(() => Compile(sql));
        Assert.Contains($"the outer column '{column}' {where}, which is not supported", e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("SELECT k FROM a WHERE v IN (SELECT v FROM b WHERE b.k = a.k ORDER BY v LIMIT 1)")]
    [InlineData("SELECT k FROM a WHERE v IN (SELECT COUNT(*) FROM b GROUP BY k ORDER BY a.v LIMIT 1)")]
    [InlineData("SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.v IN (SELECT v FROM c WHERE c.k = a.v ORDER BY v LIMIT 1))")]
    public void ALimit_IsRefused(string sql)
    {
        var e = Assert.Throws<ResolveException>(() => Compile(sql));
        Assert.Contains("LIMIT / OFFSET inside a correlated subquery is not supported", e.Message, StringComparison.Ordinal);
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
        // x has no v; b, one level out, has, and so has a, two levels out.
        string Read(string v) => Fingerprint("SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND EXISTS "
            + $"(SELECT 1 FROM (SELECT k AS j FROM c) AS x WHERE x.j = {v}))");
        Assert.Equal(Read("b.v"), Read("v"));
        Assert.NotEqual(Read("a.v"), Read("v"));

        Assert.Contains("unknown column 'nope'", Assert.Throws<ResolveException>(() => Compile(
            "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = nope)")).Message, StringComparison.Ordinal);
        Assert.Contains("unknown column 'a.nope'", Assert.Throws<ResolveException>(() => Compile(
            "SELECT (SELECT MAX(b.v + a.nope) FROM b WHERE b.k = a.k) AS m, COUNT(*) FROM a GROUP BY 1")).Message, StringComparison.Ordinal);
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
