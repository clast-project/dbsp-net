// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Sql;

/// <summary>
/// <c>PlanWeightPositivity</c> over a semi-join: it compiles to Distinct(subquery) ⋈ input, so the
/// subquery's sign is laundered and only the outer input's matters. A semi-join over an undeclared
/// table is not provably non-negative, whatever its subquery.
/// </summary>
public sealed class SemiJoinWeightPositivityTests
{
    private const string PlainDdl = "CREATE TABLE t (k INT NOT NULL, v INT NOT NULL)";

    private const string AppendOnlyDdl =
        "CREATE TABLE a (k INT NOT NULL, v INT NOT NULL) WITH ('append_only' = 'true')";

    [Theory]
    [InlineData("SELECT k, v FROM a WHERE k IN (SELECT k FROM t)", true)]
    [InlineData("SELECT k, v FROM a WHERE EXISTS (SELECT 1 FROM t WHERE t.k = a.k)", true)]
    [InlineData("SELECT k, v FROM t WHERE k IN (SELECT k FROM a)", false)]
    [InlineData("SELECT k, v FROM t WHERE EXISTS (SELECT 1 FROM a WHERE a.k = t.k)", false)]
    public void SemiJoin_IsNonNegative_ExactlyWhenItsInputIs(string sql, bool expected)
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(PlainDdl));
        resolver.Resolve(Parser.ParseStatement(AppendOnlyDdl));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
        Assert.True(Contains<SemiJoinPlan>(plan), "the query should resolve to a semi-join");
        Assert.Equal(expected, PlanWeightPositivity.IsNonNegative(plan));
    }

    private static bool Contains<T>(LogicalPlan plan) where T : LogicalPlan => plan switch
    {
        T => true,
        ProjectPlan p => Contains<T>(p.Input),
        FilterPlan f => Contains<T>(f.Input),
        _ => false,
    };
}
